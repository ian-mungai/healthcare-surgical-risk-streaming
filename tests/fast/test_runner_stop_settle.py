"""What the Silver, signal profile and Gold runs remove when a stop reaches them while a service starts. Each runner's ``main`` runs through the offline
drive of its own tests: Docker is a stand-in, whose every command goes through the project's launcher as it is, so the stop rule refuses it as a real one.
The runners are Git-ignored, so each case skips when they are not on this machine.

Failure modes covered here:

- A stop came after an ``up`` had made its container. The stop rule then refused the read of the container's labels that proves it, so the teardown never took
  the container for the run's own and left it running.
"""

from __future__ import annotations

import json
import signal
import unittest
from collections.abc import Callable
from pathlib import Path

from tests.fast import run_registry, run_save, test_cases_gold_launches, test_runner_signal_profile_minimal, test_silver_host_minimal
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner, present
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_launch_boundary import RUNNERS, SKIPPED


def is_first_service(words: list[str]) -> bool:
    return "up" in words and words[-1] == "postgres"


def starts_and_is_stopped(engine: Callable[[], Engine], words: list[str]) -> None:
    """What the ``up`` of PostgreSQL does here: its process starts, it makes its container, and then a stop reaches the run."""
    project = words[words.index("--project-name") + 1]
    launched()
    engine().add("container", f"{project}-postgres-1", f"{run_registry.COMPOSE_LABEL}={project}")
    signal.raise_signal(signal.SIGTERM)


@unittest.skipUnless(all(present(name) for name in RUNNERS), SKIPPED)
class StopDuringAnUp(unittest.TestCase):
    def stopped_run(self, name: str) -> tuple[int, Path, Engine]:
        """The exit code, the run folder and what the stand-in engine holds after ``main`` of the runner ``name``, stopped during its first ``up``."""
        if name in ("silver_cases", "gold_dimensions"):
            seen: list[Engine] = []

            def during(words: list[str], held: Engine) -> None:
                seen[:] = [held]
                if is_first_service(words):
                    starts_and_is_stopped(lambda: held, words)

            launches = test_cases_gold_launches.Launches(methodName="drive")
            self.addCleanup(launches.doCleanups)
            code, _, _, folder = launches.drive_with_folder(name, during)
            return code, folder, seen[0]
        if name == "signal_profile":
            local = test_runner_signal_profile_minimal.LocalRun(methodName="drive")
            self.addCleanup(local.doCleanups)

            def refused(words: list[str]) -> bool:
                if is_first_service(words):
                    starts_and_is_stopped(lambda: local.held, words)
                return False

            code, folder, *_ = local.drive(refused)
            return code, folder, local.held
        drives = test_silver_host_minimal
        host = (drives.SignalsHostMinimal if name == "silver_signals" else drives.HypotensionHostMinimal)(methodName="drive_local")
        self.addCleanup(host.doCleanups)

        def stopped(words: list[str]) -> bool:
            if is_first_service(words):
                starts_and_is_stopped(lambda: host.engine, words)
            return False

        code, _, _, held, folder = host.drive_local(import_runner(name), stopped)
        return code, folder, held

    def test_a_stop_during_the_first_up_leaves_no_container_that_the_up_made(self) -> None:
        for name in RUNNERS:
            with self.subTest(runner=name):
                code, folder, held = self.stopped_run(name)
                record = json.loads((folder / "record.json").read_text())
                self.assertEqual(1, code)
                self.assertEqual(f"blocked: {run_save.INTERRUPTED}", record["outcome"])
                self.assertEqual([], [key for key in held.held if key[0] == "container"])


if __name__ == "__main__":
    unittest.main()
