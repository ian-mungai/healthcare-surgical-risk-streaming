"""The memory gate and the bounded waits of a host batch run. How a run ends is the shared minimal run's (``tests/fast/test_run_minimal.py``) and its removals
are the host run's own cases (``tests/slow/test_stream_group_runs.py``).

The runners are untracked, so the tests run only where they are on disk. Nothing starts.

Failure modes covered here:

- The memory gate reads Docker's own figures and not the host's available memory, ignores the reserve of ``compose/limits.yml``, or counts a limit of another
  service.
- A poll of a bounded wait gets its own full timeout instead of what is left, so the wait passes its deadline.
"""

from __future__ import annotations

import importlib
import unittest
from types import ModuleType

from scripts.stack.limits import load_limits
from tests.e2e.run_record import ROOT
from tests.fast.runner_import import import_runner

RUNNERS = (ROOT / "tests" / "e2e" / "stream_host.py", ROOT / "tests" / "e2e" / "stream_features.py")


@unittest.skipUnless(all(path.is_file() for path in RUNNERS), "the temporary runners are not in this checkout")
class FinishCase(unittest.TestCase):
    def setUp(self) -> None:
        self.host: ModuleType = import_runner("stream_host")


class Memory(FinishCase):
    LIMITS = {"MEM_LIMIT_REPLAY": "1024m", "MEM_LIMIT_SPARK_SILVER": "4096m", "MEM_LIMIT_KAFKA": "9999m"}

    def reserve(self) -> int:
        return load_limits().host_reserve_mib

    def test_the_need_is_the_reserve_of_the_limits_file_and_the_replay_and_spark_limits_only(self) -> None:
        needed = self.reserve() + 1024 + 4096
        ok, text = self.host.memory_gate(self.LIMITS, needed)
        self.assertTrue(ok, text)
        self.assertIn(str(needed), text)
        ok, text = self.host.memory_gate(self.LIMITS, needed - 1)
        self.assertFalse(ok, text)

    def test_the_gate_reads_the_hosts_available_memory_with_the_admission_checks_reader(self) -> None:
        self.assertIs(self.host.read_available_mib, importlib.import_module("scripts.stack.admission").read_available_mib)
        self.assertFalse(hasattr(self.host, "free_memory"))

    def test_a_limit_that_is_not_in_mib_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            self.host.memory_gate({"MEM_LIMIT_REPLAY": "1g", "MEM_LIMIT_SPARK_SILVER": "4096m"}, 100000)


class Remaining(FinishCase):
    def test_a_poll_gets_what_is_left_of_the_wait_and_never_more_than_its_cap(self) -> None:
        self.assertEqual(60, self.host.remaining(1000.0, 60, now=900.0))
        self.assertEqual(30.0, self.host.remaining(1000.0, 60, now=970.0))

    def test_a_wait_with_a_second_or_less_left_blocks_the_run(self) -> None:
        with self.assertRaises(self.host.Blocked):
            self.host.remaining(1000.0, 60, now=999.5)
        with self.assertRaises(self.host.Blocked):
            self.host.remaining(1000.0, 60, now=1100.0)


if __name__ == "__main__":
    unittest.main()
