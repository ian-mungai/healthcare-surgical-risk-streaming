"""The Bronze clinical and laboratory runner removes a container that passed its deadline through the shared cleaner, and goes on only after the engine says
that it holds no container of that name.

The runner stays untracked, so each test skips when it is not on this machine. Docker is a fake: no Docker runs here.

Failure modes covered here:

- The removal ran once and its result was ignored, so the runner started the job again while the stalled container could still run.
- A read that failed or timed out ended the removal.
- A removal that failed or timed out was not tried again.
- A removal that exited 0 was taken as proof, with no read after it.
- A container was removed whose labels the engine did not confirm as the run's.
- A container that stays, or reads that never succeed, did not stop the run.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.process import TimeoutExpired
from tests.fast import proven_gate, run_minimal, run_registry
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import inspect_reply

RUN_HEX = "0a1b2c3d"
PROJECT = f"p5-clinlab-{RUN_HEX}"
LABELS = (0, json.dumps({"com.docker.compose.project": PROJECT}) + "\n")
OTHERS = (0, json.dumps({"com.docker.compose.project": "another"}) + "\n")
GONE = (1, "")
NONE_LISTED = (0, "")
FAILED = (1, "")
Reply = tuple[int, str] | BaseException


def late() -> TimeoutExpired:
    return TimeoutExpired("docker", 1)


class Engine:
    """The engine of the shared cleaner: each inspect, listing and removal takes the next reply of its list (the last one repeats). An inspect that
    succeeds holds the labels of its reply and names the container that it was asked for."""

    def __init__(self, inspects: list[Reply], listings: list[Reply] | None = None, removals: list[Reply] | None = None) -> None:
        self.replies = {"inspect": list(inspects), "ps": list(listings or [NONE_LISTED]), "rm": list(removals or [(0, "")])}
        self.calls: list[list[str]] = []

    def __call__(self, words: list[str]) -> tuple[int, str]:
        if words[:2] == ["volume", "ls"]:
            # The gate's listing of the volumes before the run's first one-off: none.
            return NONE_LISTED
        self.calls.append(words)
        kind = "inspect" if words[1] == "inspect" else "ps" if words[0] == "ps" else "rm"
        replies = self.replies[kind]
        reply = replies.pop(0) if len(replies) > 1 else replies[0]
        if isinstance(reply, BaseException):
            raise reply
        if kind == "inspect" and reply[0] == 0:
            return 0, inspect_reply(words, json.loads(reply[1]))
        return reply

    def removed(self) -> list[str]:
        return [words[-1] for words in self.calls if words[0] == "rm"]


class StalledContainer(unittest.TestCase):
    def stack(self, engine: Engine) -> tuple[Any, list[str]]:
        module = import_runner("bronze_clinical_lab")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stall_")))
        registry = run_registry.Registry(folder, RUN_HEX)
        record = run_minimal.MinimalRecord(feature="test", slug="bronze_clinical_lab", rerun="none", sources=(Path(str(module.__file__)),))
        stack = module.Stack(folder / "compose", record, registry, PROJECT, f"image:{RUN_HEX}")
        jobs: list[str] = []

        def job(words: list[str], _stdin: str | None) -> tuple[int, str, str]:
            jobs.append(words[words.index("--name") + 1])
            raise late()

        # The job's one-off runs through the gate (``proven_gate.one_off``): the engine creates its container, and the job stalls past its deadline once
        # started, so the engine shows no exit of it (``other``).
        self.enterContext(mock.patch.object(proven_gate, "run_command", OneOffEngine(job, other=lambda _words: (1, "", "Error: No such object\n"))))

        def docker(words: list[str]) -> tuple[int, str]:
            # Before the job launches, the read of its name (``admitted_launch.launched_one_off``) finds no container of that name.
            if not jobs and words[:2] != ["volume", "ls"]:
                return (1, "") if words[1:2] == ["inspect"] else (0, "")
            return engine(words)

        self.enterContext(mock.patch.object(run_registry, "local_docker", lambda _: docker))
        return stack, jobs

    def start(self, engine: Engine) -> tuple[bool, list[str]]:
        stack, jobs = self.stack(engine)
        return bool(stack.start("spark.jobs.bronze_clinical_lab", [])[4]), jobs

    def assert_left(self, engine: Engine) -> None:
        with self.assertRaises(RuntimeError):
            self.start(engine)

    def test_a_stalled_container_that_is_removed_and_then_gone_gives_a_stopped_run(self) -> None:
        # The first read proves the container the run's, the second lets the removal through and the third no longer holds it.
        engine = Engine([LABELS, LABELS, GONE])
        stopped, jobs = self.start(engine)
        self.assertTrue(stopped)
        self.assertEqual(jobs, engine.removed())
        self.assertEqual("ps", engine.calls[-1][0])

    def test_the_listing_asks_for_the_exact_name_of_the_container(self) -> None:
        engine = Engine([GONE])
        _, jobs = self.start(engine)
        asked = next(words for words in engine.calls if words[0] == "ps")
        self.assertIn(f"name=^/{jobs[0]}$", asked)

    def test_a_removal_that_fails_or_times_out_is_tried_again(self) -> None:
        for first in (FAILED, late()):
            with self.subTest(first=type(first).__name__):
                engine = Engine([LABELS, LABELS, LABELS, LABELS, GONE], removals=[first, (0, "")])
                stopped, jobs = self.start(engine)
                self.assertTrue(stopped)
                self.assertEqual(jobs * 2, engine.removed())

    def test_a_failed_first_read_does_not_end_the_removal(self) -> None:
        for first in (FAILED, late()):
            with self.subTest(first=type(first).__name__):
                # Round 18: the gate reads the container once itself after the job gave no state (``Cleaner.prove``), before the removal's reads; an
                # inspect that answers is followed by a listing, one that timed out is not.
                failed_listings = [FAILED] * (3 if isinstance(first, tuple) else 2)
                engine = Engine([first, first, first, LABELS, LABELS, GONE], listings=[*failed_listings, NONE_LISTED])
                stopped, jobs = self.start(engine)
                self.assertTrue(stopped)
                self.assertEqual(jobs, engine.removed())

    def test_a_removal_that_exits_zero_is_no_proof_while_the_container_is_there(self) -> None:
        self.assert_left(Engine([LABELS]))

    def test_a_container_of_other_labels_is_never_removed_and_stops_the_run(self) -> None:
        engine = Engine([OTHERS])
        self.assert_left(engine)
        self.assertEqual([], engine.removed())

    def test_reads_that_never_succeed_remove_nothing_and_stop_the_run(self) -> None:
        engine = Engine([late()])
        self.assert_left(engine)
        self.assertEqual([], engine.removed())

    def test_a_job_that_came_back_with_its_own_status_leaves_nothing_unresolved(self) -> None:
        stack, _ = self.stack(Engine([GONE]))
        for code in (0, 1, 2, 124):
            with self.subTest(code=code):
                # The engine shows the exit of the job's container, which the gate then removes.
                engine = OneOffEngine(lambda _words, _stdin, code=code: (code, "", ""))  # type: ignore[misc]
                with mock.patch.object(proven_gate, "run_command", engine):
                    self.assertEqual(code, stack.start("spark.jobs.bronze_clinical_lab", [])[0])
                self.assertEqual([], stack.registry.unresolved())

    def test_a_stalled_container_that_never_appears_is_not_removed_and_stays_unresolved(self) -> None:
        engine = Engine([GONE])
        stack, jobs = self.stack(engine)
        self.assertTrue(stack.start("spark.jobs.bronze_clinical_lab", [])[4])
        self.assertEqual([], engine.removed())
        self.assertEqual(jobs, [entry.name for entry in stack.registry.unresolved()])

    def test_a_job_whose_stalled_container_is_left_is_not_run_again(self) -> None:
        module = import_runner("bronze_clinical_lab")
        stack, jobs = self.stack(Engine([LABELS]))
        with self.assertRaises(RuntimeError):
            stack.job("write", f"branch_{RUN_HEX}", "a" * 64)
        self.assertEqual(1, len(jobs))
        self.assertGreater(module.STALL_RETRIES, 0)


if __name__ == "__main__":
    unittest.main()
