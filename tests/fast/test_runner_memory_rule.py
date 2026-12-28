"""The project's one memory rule in the local preflight of two migrated runners that no phase 2 group owns: the Docker daemon must hold the memory limits of
the services the run starts plus ``host_reserve_mib`` of ``compose/limits.yml``, never twice the limits (owner, Nov 28 and Nov 29 2026).

The runners are untracked, so the tests run only where they are on disk. ``docker info`` is a stand-in; nothing starts.

Failure modes covered here:

- A runner still asks for twice the limits, so a Docker machine that holds the limits plus the reserve is refused.
- A runner leaves the reserve out, so a machine that holds only the limits passes.
- A failed or unreadable ``docker info`` passes, also a reply in digits that are not ASCII (full-width digits that ``str.isdigit`` accepts) or a count padded
  with Unicode spaces; a reply of thousands of digits raises before the memory check is recorded; a count that ends in a carriage return passes because
  ``run_command`` converts line endings unless ``keep_newlines`` is set.
- The Bronze runner counts a Spark allowance of its own instead of the configured ``spark_bronze`` limit, or launches its Spark container with another limit
  than the one it counted.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.stack.limits import load_limits
from tests.fast import proven_gate, run_minimal, run_registry
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.runner_import import import_runner

ROOT = Path(__file__).resolve().parents[2]
RUNNERS = tuple(ROOT / "tests" / "e2e" / f"{name}.py" for name in ("silver_patient_split", "bronze_clinical_lab"))
MIB = 1024 * 1024


def needed_mib(names: tuple[str, ...], extra_mib: int = 0) -> int:
    limits = load_limits()
    return sum(limits.services[name].memory_limit_mib for name in names) + extra_mib + limits.host_reserve_mib


@unittest.skipUnless(all(path.is_file() for path in RUNNERS), "the temporary runners are not in this checkout")
class MemoryRule(unittest.TestCase):
    def record(self, module: ModuleType) -> run_minimal.MinimalRecord:
        return run_minimal.MinimalRecord(feature="stand-in", slug="memory_rule", rerun="none", sources=(Path(str(module.__file__)),))

    def preflight_passed(self, module: ModuleType, call: Any, code: int, stdout: str) -> bool:
        record = self.record(module)
        reply = SimpleNamespace(returncode=code, stdout=stdout)
        kept: list[object] = []

        def docker(*args: object, **kwargs: object) -> SimpleNamespace:
            kept.append(kwargs.get("keep_newlines"))
            return reply

        with mock.patch.object(module, "run_command", docker):
            call(record)
        self.assertEqual([True], kept, "docker info is read without keep_newlines=True, so a carriage return is converted before the check")
        seen = [item for item in record.observations if item.case == "preflight" and "memory" in item.expected]
        self.assertEqual(1, len(seen), "one memory observation")
        return bool(seen[0].passed)

    def assert_rule(self, module: ModuleType, call: Any, needed: int) -> None:
        self.assertTrue(self.preflight_passed(module, call, 0, f"{needed * MIB}\n"), "the limits plus the reserve are refused")
        self.assertFalse(self.preflight_passed(module, call, 0, f"{needed * MIB - 1}\n"), "one byte less passes")
        self.assertFalse(self.preflight_passed(module, call, 1, f"{needed * MIB * 4}\n"), "a failed docker info passes")
        self.assertFalse(self.preflight_passed(module, call, 0, ""), "an empty docker info passes")
        wide = "".join(chr(0xFF10 + int(digit)) for digit in str(needed * MIB * 4))
        self.assertFalse(self.preflight_passed(module, call, 0, f"{wide}\n"), "a reply in full-width digits passes")
        self.assertFalse(self.preflight_passed(module, call, 0, f"\u2003{needed * MIB * 4}\u2003\n"), "a count padded with Unicode spaces passes")
        self.assertFalse(self.preflight_passed(module, call, 0, f" {needed * MIB * 4}\n"), "a count with a leading space passes")
        self.assertFalse(self.preflight_passed(module, call, 0, "9" * 4301 + "\n"), "a reply of 4301 digits passes or raises")
        for ending in ("\r", "\r\n"):
            self.assertFalse(self.preflight_passed(module, call, 0, f"{needed * MIB * 4}{ending}"), "a count ending in a carriage return passes")

    def test_silver_patient_split_needs_the_limits_plus_the_reserve(self) -> None:
        module = import_runner("silver_patient_split")
        names = ("postgres", "nessie", *module.service_names(module.SPARK_JOBS))
        missing = Path(tempfile.gettempdir()) / "memory_rule_no_such_file.csv"
        self.assert_rule(module, lambda record: module.preflight(record, missing), needed_mib(names))

    def test_bronze_clinical_lab_needs_the_limits_plus_the_reserve(self) -> None:
        module = import_runner("bronze_clinical_lab")
        self.assert_rule(module, module.memory_preflight, needed_mib(("postgres", "nessie", "spark_bronze")))

    def test_bronze_clinical_lab_counts_and_launches_the_configured_spark_limit(self) -> None:
        module = import_runner("bronze_clinical_lab")
        services = {name: SimpleNamespace(memory_limit_mib=mib) for name, mib in (("postgres", 1024), ("nessie", 1024), ("spark_bronze", 6144))}
        stand_in = SimpleNamespace(services=services, host_reserve_mib=4096)
        with mock.patch.object(module, "load_limits", lambda: stand_in):
            # 1024 + 1024 + 6144 + 4096 MiB, written out so that the test does not share the runner's figure.
            self.assert_rule(module, module.memory_preflight, 12288)
            self.assertEqual(["6144m"], self.launched_memory(module))

    def launched_memory(self, module: ModuleType) -> list[str]:
        """The --memory values of the command that Stack.start sends for one Spark container, captured from the stand-in engine."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="memory_rule_")))
        registry = run_registry.Registry(folder, "0123abcd")
        stack = module.Stack(folder, self.record(module), registry, "p5-lab-0123abcd", "spark:test")
        sent: list[list[str]] = []

        def engine(args: list[str], **_: object) -> tuple[int, str, str]:
            sent.append(list(args))
            return 0, "", ""

        def job(words: list[str], _stdin: str | None) -> tuple[int, str, str]:
            # The gate creates, starts, reads and removes the one-off itself (``proven_gate.one_off``); the stand-in engine gives its command here.
            sent.append(["docker", *words])
            return 0, "", ""

        stack.run = engine
        with mock.patch.object(proven_gate, "run_command", OneOffEngine(job)):
            stack.start("spark.jobs.stand_in", [])
        (command,) = [args for args in sent if args[:2] == ["docker", "run"]]
        return [command[index + 1] for index, word in enumerate(command) if word == "--memory"]


if __name__ == "__main__":
    unittest.main()
