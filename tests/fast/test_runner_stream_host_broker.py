"""The broker restart of the local streaming run (``tests/e2e/stream_features.py``), on the broker of the run's own Compose project, always starts the broker
again and proves the recovery with the job that was running when the broker went down. The restart of the deployed broker is not a case of the host batch: it is
a case of a separate procedure, ``tests/e2e/deployed_faults.py``, which runs the same restart after the host batch's control on the owner's confirmation.

The runner is untracked, so the tests run only where it is on disk. Nothing starts: stand-ins answer every command and the clock is a counter.

Failure modes covered here:

- A read of the committed offsets, the check that input is still unread, the deadline of the gate or the stop itself fails with the broker down, and the
  start is skipped, so the broker stays stopped.
- The recovery is shown by a replacement job, by a job that ran to its deadline and exited 0, or by offsets that were committed before the broker went down.
- A Ctrl-C or a SIGTERM that arrives while the broker is down stops the start, so the broker stays stopped.
- A read of the committed offsets that succeeds only after the deadline of the recovery is taken as the recovery.
- A restore that fails is not recorded as a failed observation that names the fix to make by hand, before the error goes on.
- A stop that answers 0 while the broker still runs is taken as the broker going down, so the unread offsets are checked against a broker that never stopped.
- The stop or the recovery acts on, or is shown by, another container than the run's own broker: one whose labels are not the run's, or one that took its
  place.
- With no ID read before the stop, the restore starts a container by its name and records a restore that no baseline supports.
- The restore sends its start by name, so it can start another container than the one that was read before the stop, or it passes without that one running
  healthy.
- A health read or a pause of the restore is given more time than the restore has left, so a healthy reply after the deadline passes the restore.
"""

from __future__ import annotations

import json
import os
import signal
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from scripts.process import CompletedProcess
from tests.fast import run_minimal, run_registry
from tests.fast.gate_stand_in import bare
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import inspect_reply

ROOT = Path(__file__).resolve().parents[2]
RUNNERS = (ROOT / "tests" / "e2e" / "stream_features.py",)


def done(code: int = 0, text: str = "", error: str = "") -> CompletedProcess[str]:
    return CompletedProcess(["docker"], code, text, error)


class Clock:
    """A clock that only moves when a step sleeps, so a deadline can pass in a test."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeStack:
    """The calls of the restart, in order, with the answers of the test."""

    def __init__(self, module: ModuleType, committed: list[dict[int, int] | Exception], running: list[bool] | None = None) -> None:
        self.module = module
        self.events: list[str] = []
        self.committed = list(committed)
        self.running = list(running or [True])
        self.fail_stop: Exception | None = None
        self.fail_start: Exception | None = None
        self.containers: list[str] = []
        self.on_stop: Callable[[], None] | None = None
        self.on_start: Callable[[], None] | None = None
        self.on_read: Callable[[], None] | None = None
        self.record = run_minimal.MinimalRecord(feature="stand-in", slug="stream_features", rerun="none", sources=(Path(str(module.__file__)),))

    def stop_broker(self, timeout: float) -> None:
        self.events.append("stop")
        if self.on_stop:
            self.on_stop()
        if self.fail_stop:
            raise self.fail_stop

    def start_broker(self, timeout: float) -> None:
        self.events.append("start")
        if self.on_start:
            self.on_start()
        if self.fail_start:
            raise self.fail_start
        self.events.append("ready")

    def committed_offsets(self, container: str, case: str, timeout: float = 60, *, strict: bool = False) -> dict[int, int]:
        self.events.append("committed")
        self.containers.append(container)
        if self.on_read:
            self.on_read()
        answer = self.committed.pop(0) if len(self.committed) > 1 else self.committed[0]
        if isinstance(answer, Exception):
            raise answer
        return answer

    def docker(self, *arguments: str, timeout: float = 60) -> CompletedProcess[str]:
        self.events.append("inspect")
        self.containers.append(arguments[-1])
        state = self.running.pop(0) if len(self.running) > 1 else self.running[0]
        return done(0, "true\n" if state else "false\n")


@unittest.skipUnless(all(path.is_file() for path in RUNNERS), "the temporary runners are not in this checkout")
class RestartCase(unittest.TestCase):
    def setUp(self) -> None:
        self.features: ModuleType = import_runner("stream_features")
        self.clock = Clock()
        patched = mock.patch.object(self.features, "time", mock.Mock(monotonic=self.clock.monotonic, sleep=self.clock.sleep))
        patched.start()
        self.addCleanup(patched.stop)
        self.blocked = self.features.Blocked

    def deadline(self) -> float:
        return self.clock.now + 180


class StopAndStart(RestartCase):
    def test_the_broker_is_started_after_the_read_of_the_offsets(self) -> None:
        stack = FakeStack(self.features, [{0: 5, 1: 9}])
        committed, behind = self.features.restart_broker_while_unread(stack, "job", "case", {0: 10, 1: 9}, self.deadline())
        self.assertEqual(["stop", "committed", "start", "ready"], stack.events)
        self.assertEqual(({0: 5, 1: 9}, {0: 10}), (committed, behind))

    def test_the_start_is_sent_when_the_read_of_the_offsets_fails(self) -> None:
        stack = FakeStack(self.features, [self.blocked("the read failed")])
        with self.assertRaisesRegex(self.blocked, "the read failed"):
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertEqual(["stop", "committed", "start", "ready"], stack.events)

    def test_the_start_is_sent_when_the_stop_itself_fails(self) -> None:
        stack = FakeStack(self.features, [{0: 5}])
        stack.fail_stop = self.blocked("the stop timed out")
        with self.assertRaisesRegex(self.blocked, "the stop timed out"):
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertEqual(["stop", "start", "ready"], stack.events)

    def test_the_start_is_sent_when_nothing_was_unread(self) -> None:
        stack = FakeStack(self.features, [{0: 10}])
        with self.assertRaisesRegex(self.blocked, "nothing was unread"):
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertEqual(["stop", "committed", "start", "ready"], stack.events)

    def test_the_start_is_sent_when_the_deadline_of_the_gate_passes_after_the_stop(self) -> None:
        stack = FakeStack(self.features, [{0: 5}])
        original = stack.stop_broker

        def late_stop(timeout: float) -> None:
            original(timeout)
            self.clock.now += 1000

        stack.stop_broker = late_stop  # type: ignore[method-assign]
        with self.assertRaises(self.blocked):
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertEqual("ready", stack.events[-1])

    def test_a_start_that_fails_is_reported_beside_the_error_that_came_first(self) -> None:
        stack = FakeStack(self.features, [self.blocked("the read failed")])
        stack.fail_start = self.blocked("the broker did not become healthy")
        with self.assertRaisesRegex(self.blocked, "did not become healthy") as caught:
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertIn("the read failed", str(caught.exception.__context__))
        (restore,) = stack.record.observations
        self.assertEqual((False, True), (restore.passed, "by hand with docker start" in restore.expected))

    def test_a_restore_that_holds_is_recorded_before_the_case_goes_on(self) -> None:
        stack = FakeStack(self.features, [{0: 5}])
        self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        (restore,) = stack.record.observations
        self.assertEqual((True, "restore"), (restore.passed, restore.step))


class Engine:
    """The Docker engine of a run's own stack as the runner reaches it: it holds the broker's container with the run's labels and answers the reads of its
    state, by its name or by its ID. ``stops`` says whether a stop takes the broker down; a stop answers 0 either way. ``state`` replaces the reply to each
    read of the broker's state after a stop, ``first`` each read before a stop, ``replaced`` gives the container that a start brings up another ID, and
    ``unhealthy`` keeps the broker from reading as healthy."""

    def __init__(
        self,
        name: str,
        label: str,
        *,
        stops: bool = True,
        state: CompletedProcess[str] | None = None,
        replaced: bool = False,
        first: CompletedProcess[str] | None = None,
        unhealthy: bool = False,
    ) -> None:
        self.name, self.label, self.stops, self.state, self.replaced = name, label, stops, state, replaced
        # The reply to each read of the broker's state before a stop, in place of the true one, and whether the broker stays unhealthy once it is started.
        self.first, self.unhealthy = first, unhealthy
        self.identity, self.running, self.stopped = "a" * 64, True, False
        self.sent: list[tuple[str, ...]] = []

    def __call__(self, *words: str, **_: object) -> CompletedProcess[str]:
        self.sent.append(words)
        if words[:2] == ("container", "inspect") and words[-1] == self.name:
            key, value = self.label.split("=", 1)
            return done(0, inspect_reply(list(words), {key: value}))
        if words[0] == "inspect" and words[-1] in (self.name, self.identity):
            if self.stopped and self.state is not None:
                return self.state
            if self.first is not None and not any("stop" in sent for sent in self.sent):
                return self.first
            running = "true" if self.running else "false"
            if "{{.State.Health.Status}}" in " ".join(words):
                return done(0, f"{self.identity} {running} {'unhealthy' if self.unhealthy or not self.running else 'healthy'}\n")
            return done(0, f"{self.identity} {running}\n" if "{{.Id}}" in " ".join(words) else f"{running}\n")
        if words[0] == "inspect" and len(words[-1]) == 64:
            # No container of that ID is there.
            return done(1)
        if words[0] == "inspect":
            return done(0, "true\n")
        if "stop" in words:
            self.stopped = True
            if self.stops:
                self.running = False
        elif "start" in words:
            self.running, self.stopped = True, False
            if self.replaced:
                self.identity = "b" * 64
        elif words[0] == "exec":
            return done(0, json.dumps({"replay_events": {"0": 5}}) + "\n")
        elif words[1:2] == ("inspect",):
            return done(1)
        return done()

    def offsets_read(self) -> bool:
        return any(words[0] == "exec" for words in self.sent)

    def verbs(self) -> list[str]:
        """The stops and starts that were sent, in order."""
        return [verb for words in self.sent for verb in ("stop", "start") if verb in words]


@unittest.skipUnless(all(path.is_file() for path in RUNNERS), "the temporary runners are not in this checkout")
class OwnBroker(RestartCase):
    """The runner's own stack over a stand-in engine: the stop and the recovery are of the run's broker container, and a stopped state is read before the
    unread offsets are checked."""

    def stack(
        self,
        *,
        label: str | None = None,
        stops: bool = True,
        state: CompletedProcess[str] | None = None,
        replaced: bool = False,
        first: CompletedProcess[str] | None = None,
        unhealthy: bool = False,
        owned: bool = True,
    ) -> tuple[Any, Engine]:
        """The run's stack with its broker's container the run's by its registry (``owned``), over an engine that holds that container with ``label``, by
        default the run's own."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="own_broker_")))
        registry = run_registry.Registry(folder, "0123abcd")
        record = run_minimal.MinimalRecord(feature="stand-in", slug="stream_features", rerun="none", sources=(Path(str(self.features.__file__)),))
        stack = self.features.StreamStack(record, registry, "replay:test", "spark:test", folder, folder)
        stack.register_project()
        broker = next(entry for entry in registry.entries("container") if entry.name == f"{stack.project}-kafka-1")
        if owned:
            registry.clear(broker)
        engine = Engine(
            broker.name, label if label is not None else broker.label, stops=stops, state=state, replaced=replaced, first=first, unhealthy=unhealthy
        )
        stack.docker = engine
        # Round 8 (F3c): the broker's stop goes through the gate's own stop, which reads the owner and sends by the module's launcher; both reach the engine.
        self.enterContext(mock.patch.object(self.features, "run_command", bare(lambda _program, words, **_: engine(*words))))
        return stack, engine

    def restart(self, stack: Any) -> tuple[dict[int, int], dict[int, int]]:
        found: tuple[dict[int, int], dict[int, int]] = self.features.restart_broker_while_unread(stack, "job", "broker_restart", {0: 10}, self.deadline())
        return found

    def test_control_the_runs_own_broker_is_stopped_read_as_stopped_and_started_again(self) -> None:
        stack, engine = self.stack()
        self.assertEqual(({0: 5}, {0: 10}), self.restart(stack))
        self.assertEqual(["stop", "start"], engine.verbs()[:2])
        stop = next(index for index, words in enumerate(engine.sent) if "stop" in words)
        read = next(index for index, words in enumerate(engine.sent) if words[0] == "exec")
        broker = f"{stack.project}-kafka-1"
        self.assertTrue(any(words[0] == "inspect" and words[-1] == broker for words in engine.sent[stop + 1 : read]), "no state was read after the stop")
        # Design M4: the stop and the start go to the broker's exact registered name, never to an ID that a read answered.
        # Round 8 (F3c): the planned stop is the gate's, which names its grace period (``BROKER_STOP_SECONDS``, Docker's own default of 10 seconds).
        grace = str(self.features.BROKER_STOP_SECONDS)
        self.assertEqual(
            [("stop", "--time", grace, broker), ("start", broker)], [words for words in engine.sent if "stop" in words or "start" in words or "up" in words]
        )
        self.assertEqual([(True, "restore")], [(item.passed, item.step) for item in stack.record.observations])

    def test_a_stop_that_answers_0_while_the_broker_still_runs_blocks_the_case_before_the_offsets_are_read(self) -> None:
        stack, engine = self.stack(stops=False)
        with self.assertRaises(self.blocked):
            self.restart(stack)
        self.assertFalse(engine.offsets_read(), "the unread offsets were checked with the broker never down")
        self.assertIn("start", engine.verbs(), "the broker was not started again")

    def test_a_stopped_state_that_cannot_be_read_or_is_of_another_form_blocks_the_case(self) -> None:
        replies = {
            "the read fails": done(1, f"{'a' * 64} false\n"),
            "a blank reply": done(0, ""),
            "no ID": done(0, "false\n"),
            "more words": done(0, f"{'a' * 64} false false\n"),
            "two lines": done(0, f"{'a' * 64} false\n{'a' * 64} false\n"),
            "another container": done(0, f"{'b' * 64} false\n"),
        }
        for label, reply in replies.items():
            with self.subTest(label):
                stack, engine = self.stack(state=reply)
                with self.assertRaises(self.blocked):
                    self.restart(stack)
                self.assertFalse(engine.offsets_read())

    def test_a_broker_whose_name_the_run_did_not_launch_is_never_stopped_or_started(self) -> None:
        """Design M4: the broker is the run's by its registry alone (its name was read free before its launch); no label read decides."""
        stack, engine = self.stack(owned=False)
        with self.assertRaises(self.blocked):
            self.restart(stack)
        self.assertEqual([], [words for words in engine.sent if "stop" in words or "start" in words or "up" in words])
        self.assertFalse(engine.offsets_read())

    @staticmethod
    def started(engine: Engine) -> list[tuple[str, ...]]:
        """Each command that was sent that can start a container: a start, or a Compose ``up``."""
        return [words for words in engine.sent if "start" in words or "up" in words]

    def test_with_no_id_read_before_the_stop_nothing_is_started_and_the_restore_does_not_pass(self) -> None:
        replies = {"the read fails": done(1, f"{'a' * 64} true\n"), "a blank reply": done(0, ""), "no ID": done(0, "true\n")}
        for label, reply in replies.items():
            with self.subTest(label):
                stack, engine = self.stack(first=reply)
                with self.assertRaises(self.blocked):
                    self.restart(stack)
                self.assertEqual([], self.started(engine), "a container was started with no ID read before the stop")
                self.assertEqual([], [words for words in engine.sent if "stop" in words])
                self.assertEqual([(False, "restore")], [(item.passed, item.step) for item in stack.record.observations])

    def test_a_read_of_another_id_after_the_stop_starts_only_the_broker_s_registered_name(self) -> None:
        stack, engine = self.stack(state=done(0, f"{'b' * 64} false\n"))
        with self.assertRaises(self.blocked):
            self.restart(stack)
        self.assertEqual([("start", f"{stack.project}-kafka-1")], self.started(engine))

    def test_a_restore_passes_only_when_the_id_that_was_read_before_the_stop_runs_healthy(self) -> None:
        stack, engine = self.stack(unhealthy=True)
        with self.assertRaises(self.blocked):
            self.restart(stack)
        self.assertEqual([("start", f"{stack.project}-kafka-1")], self.started(engine))
        self.assertEqual([(False, "restore")], [(item.passed, item.step) for item in stack.record.observations])

    def test_a_start_that_brings_up_another_container_is_no_restore(self) -> None:
        stack, _ = self.stack(replaced=True)
        with self.assertRaises(self.blocked):
            self.restart(stack)
        self.assertEqual([(False, "restore")], [(item.passed, item.step) for item in stack.record.observations])

    def test_a_healthy_reply_that_arrives_after_the_restore_deadline_is_no_restore(self) -> None:
        stack, engine = self.stack()
        limits: list[float] = []

        def slow(*words: str, timeout: float = 60, **rest: object) -> CompletedProcess[str]:
            # After the start, each health read takes all the time it is given and the broker answers healthy only at its end.
            if words[0] == "inspect" and "{{.State.Health.Status}}" in " ".join(words):
                limits.append(timeout)
                self.clock.now += timeout
            return engine(*words, timeout=timeout, **rest)

        stack.docker = slow
        stack.broker_identity, stack.broker_target = "a" * 64, f"{stack.project}-kafka-1"
        engine.running = False
        start = self.clock.now
        with self.assertRaises(self.blocked):
            stack.start_broker(30)
        self.assertTrue(all(limit <= 30 for limit in limits), f"a health read was given more time than the restore had left: {limits}")
        self.assertLessEqual(self.clock.now - start, 30 + 1e-9, "the restore waited past its deadline")


class Terminated(BaseException):
    """What a handler of SIGTERM raises in these cases."""


class Interrupts(RestartCase):
    """The broker is down from the stop to the end of its start. A signal in that time waits until the broker is running and healthy again."""

    def setUp(self) -> None:
        super().setUp()
        saved = signal.signal(signal.SIGTERM, self.raise_terminated)
        self.addCleanup(signal.signal, signal.SIGTERM, saved)
        saved = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, saved)
        self.before = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)}

    @staticmethod
    def raise_terminated(signum: int, frame: object) -> None:
        raise Terminated

    def test_a_sigterm_during_the_start_does_not_end_the_start_and_is_raised_again_after_it(self) -> None:
        stack = FakeStack(self.features, [{0: 5}])
        stack.on_start = lambda: os.kill(os.getpid(), signal.SIGTERM)
        with self.assertRaises(Terminated):
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertEqual(["stop", "committed", "start", "ready"], stack.events)
        self.assertEqual(self.before, {number: signal.getsignal(number) for number in self.before})

    def test_a_sigint_during_the_start_does_not_end_the_start_and_raises_after_it(self) -> None:
        stack = FakeStack(self.features, [{0: 5}])
        stack.on_start = lambda: os.kill(os.getpid(), signal.SIGINT)
        with self.assertRaises(KeyboardInterrupt):
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertEqual(["stop", "committed", "start", "ready"], stack.events)

    def test_a_signal_during_the_stop_or_the_read_still_ends_with_the_start(self) -> None:
        for hook in ("on_stop", "on_read"):
            with self.subTest(hook=hook):
                stack = FakeStack(self.features, [{0: 5}])
                setattr(stack, hook, lambda: os.kill(os.getpid(), signal.SIGTERM))
                with self.assertRaises(Terminated):
                    self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
                self.assertEqual("ready", stack.events[-1])

    def test_a_signal_during_a_start_that_fails_still_reaches_the_caller_and_the_failure_stays_visible(self) -> None:
        stack = FakeStack(self.features, [{0: 5}])
        stack.on_start = lambda: os.kill(os.getpid(), signal.SIGINT)
        stack.fail_start = self.blocked("the broker did not become healthy")
        with self.assertRaises(KeyboardInterrupt) as caught:
            self.features.restart_broker_while_unread(stack, "job", "case", {0: 10}, self.deadline())
        self.assertIn("did not become healthy", str(caught.exception.__context__))


class Recovery(RestartCase):
    def test_the_recovery_is_the_original_jobs_commit_of_the_unread_offsets(self) -> None:
        stack = FakeStack(self.features, [{0: 5}, {0: 8}, {0: 10}])
        committed = self.features.await_recovery(stack, "job", "case", {0: 10}, self.deadline())
        self.assertEqual({0: 10}, committed)
        self.assertEqual({"job"}, set(stack.containers))

    def test_offsets_that_do_not_reach_every_partition_that_was_behind_are_not_a_recovery(self) -> None:
        stack = FakeStack(self.features, [{0: 10}], running=[True])
        with self.assertRaisesRegex(self.blocked, "within"):
            self.features.await_recovery(stack, "job", "case", {0: 10, 1: 7}, self.deadline())

    def test_a_job_that_ended_before_the_commit_is_no_recovery_even_with_exit_zero(self) -> None:
        stack = FakeStack(self.features, [{0: 5}], running=[True, False])
        with self.assertRaisesRegex(self.blocked, "ended before"):
            self.features.await_recovery(stack, "job", "case", {0: 10}, self.deadline())

    def test_a_poll_that_ends_after_the_deadline_blocks_the_run(self) -> None:
        stack = FakeStack(self.features, [{0: 5}], running=[True])
        with self.assertRaises(self.blocked):
            self.features.await_recovery(stack, "job", "case", {0: 10}, self.clock.now + 3)
        self.assertLess(self.clock.now, 1000 + 60)

    def test_a_read_that_succeeds_only_after_the_deadline_is_not_a_recovery(self) -> None:
        stack = FakeStack(self.features, [{0: 10}], running=[True])
        stack.on_read = lambda: setattr(self.clock, "now", self.clock.now + 500)
        with self.assertRaisesRegex(self.blocked, "within"):
            self.features.await_recovery(stack, "job", "case", {0: 10}, self.clock.now + 60)

    def test_a_read_that_returns_in_time_is_a_recovery(self) -> None:
        stack = FakeStack(self.features, [{0: 10}], running=[True])
        stack.on_read = lambda: setattr(self.clock, "now", self.clock.now + 5)
        self.assertEqual({0: 10}, self.features.await_recovery(stack, "job", "case", {0: 10}, self.clock.now + 60))

    def test_only_the_named_container_is_read(self) -> None:
        stack = FakeStack(self.features, [{0: 10}])
        self.features.await_recovery(stack, "original", "case", {0: 10}, self.deadline())
        self.assertEqual({"original"}, set(stack.containers))


if __name__ == "__main__":
    unittest.main()
