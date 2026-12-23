"""When the Silver, signal profile and Gold runners count a Compose ``up`` or a Spark one-off as sent. Each runner's own launch runs through the project's
launcher under the stop rule, and a script of the case stands in for Docker. The runners are Git-ignored, so each case skips when they are not on this machine.

Failure modes covered here:

- A launch was marked before the stop rule admitted its process, so a stop that came while the program was found left it marked, and a teardown could claim a
  container, volume or network of the same name and label that the launch did not make.
- A program that cannot start left its mark.
- A process that started and was then stopped lost its mark, so what it made was never proved and stayed behind.
"""

from __future__ import annotations

import contextlib
import signal
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from tests.e2e.run_record import ROOT
from tests.fast import run_minimal, run_registry, run_save
from tests.fast.runner_import import import_runner, present

RUN_HEX = "0a1b2c3d"
RUNNERS = ("silver_cases", "gold_dimensions", "signal_profile", "silver_signals", "silver_hypotension")
SKIPPED = "the runners are Git-ignored and not in this checkout"
# The stand-in for Docker: it answers every command with exit 0 and no output, and runs ``launched`` for the one that the case watches (an ``up``, or the
# ``compose run`` of a one-off).
SCRIPT = '#!/bin/sh\ncase " $* " in\n  *" up "*|*" --entrypoint "*) {launched} ;;\nesac\nexit 0\n'
# The launched program stops the run that started it, so the stop reaches a launch whose process exists.
STOPS_ITS_CALLER = "kill -TERM $PPID; exec /bin/sleep 1"


def is_launch(words: list[str]) -> bool:
    return "up" in words or "--entrypoint" in words


def stack_of(module: ModuleType, name: str, folder: Path) -> Any:
    """The runner's own stack for a new project, with a Compose copy that holds the tracked service files and a registry of what its project can make."""
    project = f"launch-{RUN_HEX}"
    compose = folder / "compose"
    (compose / "services").mkdir(parents=True)
    for path in (ROOT / "compose" / "services").glob("*.yml"):
        (compose / "services" / path.name).write_text(path.read_text())
    data = folder / "data"
    data.mkdir()
    sources = (Path(str(module.__file__)),)
    record = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=sources)
    kind = module.GoldStack if name == "gold_dimensions" else module.Stack
    stack = kind(compose, project, data, record)
    stack.registry = run_registry.Registry(Path(tempfile.mkdtemp(prefix="registry_", dir=folder)), RUN_HEX)
    run_registry.register_compose(stack.registry, project, module.SERVICES, module.VOLUMES)
    return stack


def one_off(name: str, stack: Any) -> object:
    """One Spark one-off of the runner's own job launch."""
    if name == "silver_cases":
        return stack.stand_in("unmark", "a-branch")
    if name == "gold_dimensions":
        return stack.stand_in("gold_dump", "a-branch")
    if name == "signal_profile":
        return stack.job(["-m", "spark.jobs.signal_profile", "verify", "--branch", "a-branch"])
    return stack.job(["-m", f"spark.jobs.{name}", "verify", "--branch", "a-branch"])


@unittest.skipUnless(all(present(name) for name in RUNNERS), SKIPPED)
class LaunchBoundary(unittest.TestCase):
    def sent_by(self, name: str, launch: Callable[[Any], object], *, found: str, stop_while_found: bool = False) -> tuple[list[str], type | None]:
        """The registered resources that the runner counts as sent after ``launch``, and the kind of what the launch raised. ``found`` is the program that the
        launcher finds for the watched command; ``stop_while_found`` sends the run a stop while it finds it."""
        module = import_runner(name)
        base = module.base if name == "gold_dimensions" else module
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="launch_boundary_")))
        script = folder / "docker"
        script.write_text(SCRIPT.format(launched=found))
        script.chmod(0o700)
        stack = stack_of(module, name, folder)
        watched: list[bool] = []

        def told(real: Callable[..., Any]) -> Callable[..., Any]:
            def call(program: str, arguments: list[str], **given: Any) -> Any:
                watched[:] = [is_launch(list(arguments))]
                return real(program, arguments, **given)

            return call

        raised: type | None = None
        with run_save.stop_rule() as controller:

            def resolve(*_: object) -> str:
                if watched == [True]:
                    if stop_while_found:
                        controller.arrive(signal.SIGTERM)
                    if found == "missing":
                        return str(folder / "no-such-program")
                return str(script)

            patches = [mock.patch.object(base, "run_command", told(base.run_command)), mock.patch("scripts.process.resolve", resolve)]
            if hasattr(base, "run_discarding_output"):
                patches.append(mock.patch.object(base, "run_discarding_output", told(base.run_discarding_output)))
            with contextlib.ExitStack() as held:
                for patch in patches:
                    held.enter_context(patch)
                try:
                    launch(stack)
                except BaseException as error:
                    raised = type(error)
        return [entry.name for entry in stack.registry.entries() if stack.registry.sent(entry)], raised

    def launches(self, name: str) -> list[tuple[str, Callable[[Any], object]]]:
        return [("an up", lambda stack: stack.up("postgres")), ("a Spark one-off", lambda stack: one_off(name, stack))]

    def test_a_stop_that_comes_while_the_program_is_found_marks_nothing(self) -> None:
        for name in RUNNERS:
            for label, launch in self.launches(name):
                with self.subTest(runner=name, launch=label):
                    sent, raised = self.sent_by(name, launch, found="exit 0", stop_while_found=True)
                    self.assertEqual(run_save.Stopped, raised)
                    self.assertEqual([], sent)

    def test_a_program_that_cannot_start_marks_nothing(self) -> None:
        for name in RUNNERS:
            for label, launch in self.launches(name):
                with self.subTest(runner=name, launch=label):
                    sent, raised = self.sent_by(name, launch, found="missing")
                    self.assertEqual(FileNotFoundError, raised)
                    self.assertEqual([], sent)

    def test_a_launch_whose_process_started_keeps_its_mark_when_a_stop_then_ends_it(self) -> None:
        for name in RUNNERS:
            for label, launch in self.launches(name):
                with self.subTest(runner=name, launch=label):
                    sent, _ = self.sent_by(name, launch, found=STOPS_ITS_CALLER)
                    self.assertIn(f"launch-{RUN_HEX}_default", sent)


if __name__ == "__main__":
    unittest.main()
