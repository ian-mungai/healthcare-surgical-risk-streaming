"""A runner that removes containers after a deadline or a failure keeps every ID that a listing returned, tries the removal again, removes an ID that only
the last listing returned, and counts them gone only after a listing that succeeds and is empty. While that is not proven, no later case runs.

The ignored runners skip when they are not on this machine. Docker, the host and SSH are fakes: nothing here reaches an engine.

Failure modes covered here:

- A listing that failed lost the IDs that an earlier one returned: the removal ran once (Bronze host).
- An ID that only the last listing returned was never removed (Bronze clinical and laboratory).
- A removal that ran once with its result ignored counted as done: a streaming run's container, the table checks' job that passed its deadline and the
  capacity probe, whose failed listing read as "none left".
- A cleanup of a streaming or replay case ran by itself when a stop cut the case short, outside the journaled teardown and without its blocked signals.
- A later case or container started while an earlier one was not proven gone (table checks, Bronze host).
- The run's own broker is stopped or started by an ID that a read answered, also one beside a diagnostic on standard error, and not by its exact registered
  name (design M4; reviewer case of round 6).
- A replay container's removal whose client was not confirmed stopped is proved by a later empty listing (Bronze host).
"""

from __future__ import annotations

import contextlib
import json
import tempfile
import unittest
from collections.abc import Collection
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import cleanup_engine
from scripts.process import CompletedProcess, ProcessGroupSurvived, TimeoutExpired
from scripts.stack import spark_slot
from tests.e2e.run_record import Record
from tests.fast import run_minimal, run_registry, run_save
from tests.fast.gate_stand_in import bare, bare_words
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner
from tests.fast.spark_engine import separate_runs
from tests.fast.test_run_registry import Engine, inspect_reply

ONE, TWO = "1" * 64, "2" * 64


def record() -> Record:
    return Record(feature="test", slug="test", rerun="none")


class Replies:
    """A listing that gives each reply in turn (an ID list, or None for a listing that failed; the last one repeats) and the removals that it was asked for."""

    def __init__(self, *replies: Collection[str] | None, fails: bool = False) -> None:
        self.replies, self.fails = list(replies), fails
        self.listings = 0
        self.removed: list[list[str]] = []

    def listing(self) -> list[str] | None:
        reply = self.replies[min(self.listings, len(self.replies) - 1)]
        self.listings += 1
        return None if reply is None else list(reply)

    def remove(self, ids: list[str]) -> None:
        self.removed.append(list(ids))
        if self.fails:
            raise TimeoutExpired("docker", 1)

    def attempts(self, identifier: str) -> int:
        return sum(identifier in ids for ids in self.removed)


class SharedRemoval(unittest.TestCase):
    def gone(self, replies: Replies, known: set[str] | None = None, **keywords: Any) -> tuple[bool, set[str]]:
        from tests.fast.owned_removal import remove_until_gone

        kept = set(known or ())
        return remove_until_gone(replies.listing, replies.remove, known=kept, **keywords), kept

    def test_only_a_listing_that_succeeds_and_is_empty_proves_the_containers_gone(self) -> None:
        self.assertEqual((True, set()), self.gone(Replies([ONE], [])))
        for replies in (Replies([ONE]), Replies(None), Replies([ONE], None)):
            with self.subTest(replies=replies.replies):
                self.assertFalse(self.gone(replies)[0])

    def test_every_id_is_kept_over_failed_listings_and_removed_again(self) -> None:
        replies = Replies([ONE], [TWO], None)
        done, kept = self.gone(replies)
        self.assertEqual((False, {ONE, TWO}), (done, kept))
        self.assertEqual([ONE, TWO], replies.removed[-1])
        self.assertGreaterEqual(replies.attempts(ONE), 3)

    def test_an_id_that_only_the_last_listing_returns_is_removed_and_a_listing_after_it_proves_it(self) -> None:
        replies = Replies(None, None, None, [TWO], [])
        done, _ = self.gone(replies)
        self.assertEqual((True, 1), (done, replies.attempts(TWO)))

    def test_a_name_is_removed_while_no_listing_has_answered_and_a_failing_removal_does_not_end_it(self) -> None:
        replies = Replies(None, fails=True)
        self.assertFalse(self.gone(replies, fallback=["job-name"])[0])
        self.assertEqual(3, replies.attempts("job-name"))

    def test_no_removal_starts_after_the_deadline(self) -> None:
        replies = Replies([ONE])
        left = iter([True, False])
        self.assertFalse(self.gone(replies, within=lambda: next(left, False))[0])
        self.assertEqual(1, len(replies.removed))


def noted(into: list[str], word: str, answer: bool) -> bool:
    """Note that a removal was asked for ``word`` and give ``answer``."""
    into.append(word)
    return answer


class StreamStacks(unittest.TestCase):
    """A container of a streaming run that a case removes goes through the run's shared cleaner, and counts as gone only when the engine holds it no longer. A
    run that stops in the middle of a case removes nothing of its own: every removal is a journaled step of the minimal run's teardown, which runs with the
    stop signals blocked."""

    def test_a_removal_that_exits_zero_and_leaves_the_container_is_not_a_removal(self) -> None:
        module, engine = import_runner("stream_features"), Engine()
        stack = object.__new__(module.StreamStack)
        stack.project, stack.containers = "p8-stream-0123abcd", {}
        stack.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="rooms_"))), "0123abcd")
        entry = stack.container_entry("p8-stream-0123abcd-job-1")
        stack.registry.created(entry)
        engine.add("container", entry.name, stack.compose_label)

        def lying(program: str, given: list[str], **_: Any) -> SimpleNamespace:
            words = bare_words(program, given)
            code, out = (0, "") if words[0] == "rm" else engine(words)
            return SimpleNamespace(returncode=code, stdout=out, stderr="")

        # The cleaner reaches the engine through the run's Docker step gate (round 7), whose launcher is the runner's own.
        self.enterContext(mock.patch.object(module, "run_command", lying))
        self.assertFalse(stack.remove_container(entry.name))

    def test_a_ten_room_run_that_stops_removes_nothing_itself_and_registers_no_cleanup(self) -> None:
        module = import_runner("stream_host")
        removed: list[str] = []

        def stop_here(_: Any) -> str:
            raise run_save.Stopped

        stack = SimpleNamespace(
            token=ONE[:8],
            env={},
            new_input_topic=lambda _: "in",
            new_output_topic=lambda _: "out",
            declare_reference=lambda _: None,
            platform_container=lambda _: "kafka",
            start_detached=lambda *_: "job",
            container_identity=lambda _: ONE,
            remove_container=lambda name: noted(removed, name, False),
            start_replay_detached=stop_here,
            ok=lambda result, _: result,
        )
        case = SimpleNamespace(freeze=lambda: None, build_manifest=lambda: SimpleNamespace(occurrences={}))
        stubs = {"Case": lambda *_: case, "ten_room_document": lambda *_: {}, "expected_features": lambda *_: {}}
        with contextlib.ExitStack() as patches:
            for name, value in {**stubs, "rooms_sampler": lambda *_: contextlib.nullcontext()}.items():
                patches.enter_context(mock.patch.object(module, name, value))
            with run_save.stop_rule() as controller:
                with self.assertRaises(run_save.Stopped):
                    module.ten_rooms(stack, record(), {}, {})
                self.assertEqual(([], []), (removed, controller.cleanups))

    def test_a_service_case_that_stops_removes_no_service_container_itself(self) -> None:
        module = import_runner("stack_replay")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="services_")))
        (folder / "manifest_reference.json").write_text("{}")
        removed: list[str] = []

        class Stood:
            def __init__(self, _stack: Any, _base: Any, label: str) -> None:
                self.label = label

            def record(self, **_: Any) -> dict[str, str]:
                return {"run_id": "replay_0123abcd", "state_dir": "/s"}

            def plant(self, *_: Any) -> None:
                return None

            def start(self) -> None:
                raise run_save.Stopped

            def stop(self) -> None:
                removed.append(self.label)

        self.enterContext(mock.patch.object(module, "Service", Stood))
        stack = SimpleNamespace(run_dir=folder)
        for case in (module.service_serve_cases, module.service_stop_cases, module.service_stop_during_verification_cases):
            with self.subTest(case=case.__name__):
                with self.assertRaises(run_save.Stopped):
                    case(stack, record(), module.ITERATION)
                self.assertEqual([], removed)


def bronze_registry(case: unittest.TestCase) -> run_registry.Registry:
    return run_registry.Registry(Path(case.enterContext(tempfile.TemporaryDirectory(prefix="owned_bronze_"))), "abc123")


class BronzeHost(unittest.TestCase):
    """The Bronze host run's removal of its replay containers: by the registry entry of each launch name that the listing shows, whose creation the run
    proved."""

    NAME = "p5h_abc123_c1"

    def run_of(self, inventories: list[list[tuple[str, str]] | None], *, survived: bool = False) -> tuple[bool, list[str]]:
        """``stop_containers`` over ``inventories``; every removal fails, or with ``survived`` ends with a client whose stop was not confirmed."""
        module = import_runner("bronze_host")
        separate_runs(self)
        removed: list[str] = []
        registry = bronze_registry(self)
        registry.created(registry.add("container", self.NAME))

        def docker_split(*arguments: str, **_: Any) -> tuple[int, str, str]:
            if arguments[:2] == ("container", "inspect"):
                return 0, inspect_reply(list(arguments), {run_registry.RUN_LABEL: registry.run}), ""
            removed.append(arguments[-1])
            if survived:
                raise ProcessGroupSurvived("a stand-in removal client whose stop was not confirmed")
            return 255, "", "TimeoutExpired"

        steps = iter(inventories)
        now = [0.0]

        def sleep(seconds: float) -> None:
            now[0] += module.PENDING_SETTLE_SECONDS / 2

        # The run's teardown and the stack share one clock, as on the host.
        clock = SimpleNamespace(monotonic=lambda: now[0], sleep=sleep)
        for patched in (cleanup_engine, spark_slot):
            self.enterContext(mock.patch.object(patched, "time", clock))
        stack = SimpleNamespace(
            registry=registry,
            pending={self.NAME: 0.0},
            ended={self.NAME: 0.0},
            launched=[self.NAME],
            settle_until=None,
            capped=lambda limit: limit,
            docker_split=docker_split,
            containers_clear=True,
            inventory=lambda **_: next(steps, inventories[-1]),
            clock=lambda: now[0],
            sleep=sleep,
        )
        clean = module.stop_containers(SimpleNamespace(stack=stack, registry=registry, nessie=None))
        return clean, removed

    def test_a_container_that_a_listing_showed_is_asked_to_go_again_while_the_listings_fail(self) -> None:
        clean, removed = self.run_of([[(ONE, self.NAME)], None])
        self.assertFalse(clean)
        self.assertGreaterEqual(removed.count(self.NAME), 3, removed)

    def test_a_replay_removal_whose_client_was_not_confirmed_stopped_is_not_proved_by_an_empty_listing(self) -> None:
        clean, removed = self.run_of([[(ONE, self.NAME)], []], survived=True)
        self.assertFalse(clean)
        self.assertIn(self.NAME, removed)

    def test_a_container_first_seen_in_the_last_listing_is_removed_and_a_listing_after_it_proves_it(self) -> None:
        clean, removed = self.run_of([None, None, None, None, None, None, [(TWO, self.NAME)], []])
        self.assertTrue(clean)
        self.assertIn(self.NAME, removed)

    def stack(self, code: int) -> tuple[Any, Any, list[list[str]]]:
        module = import_runner("bronze_host")
        sent: list[list[str]] = []

        def run(arguments: list[str], **_: Any) -> tuple[int, str, str]:
            # The read of a launch name before its launch (design M4): no container of that name is there.
            if arguments[1:3] == ["container", "inspect"]:
                return 1, "", "Error response from daemon: No such container\n"
            if arguments[1:2] == ["ps"]:
                return 0, "", ""
            # The SSH process of the launch starts, so the launch counts as pending until a confirmed exit.
            launched()
            sent.append(arguments)
            return code, "", ""

        minimal = run_minimal.MinimalRecord(feature="t", slug="bronze_host", rerun="none", sources=(Path(str(module.__file__)),))
        stack = module.HostStack(SimpleNamespace(run=run), minimal, bronze_registry(self))
        stack.region = "eu-west-1"
        return module, stack, sent

    def test_no_later_container_starts_while_an_earlier_launch_is_not_proven_gone(self) -> None:
        module, stack, sent = self.stack(255)
        with mock.patch.object(module, "committed_reference", lambda _: "image@sha256:x"):
            self.assertEqual(255, stack.replay(["/out/x.py"], replay_access=False)[0])
            before = len(sent)
            with self.assertRaises(module.HostError):
                stack.replay(["/out/y.py"], replay_access=False)
        self.assertEqual(before, len(sent), "a container was sent while an earlier one is pending")

    def test_a_confirmed_launch_lets_the_next_one_start(self) -> None:
        module, stack, sent = self.stack(1)
        with mock.patch.object(module, "committed_reference", lambda _: "image@sha256:x"):
            stack.replay(["/out/x.py"], replay_access=False)
            stack.replay(["/out/y.py"], replay_access=False)
        self.assertEqual(2, len(sent))


class OwnBroker(unittest.TestCase):
    """The streaming run's own broker, which the run launched under its registered name, is stopped and started by that exact name only."""

    WARNING = "WARNING: synthetic diagnostic\n"

    def setUp(self) -> None:
        self.module = import_runner("stream_features")
        self.project = "p8-stream-0123abcd"
        self.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="own_broker_"))), "0123abcd")
        self.stack = object.__new__(self.module.StreamStack)
        self.stack.project, self.stack.registry, self.stack.containers, self.stack.broker_identity = self.project, self.registry, {}, None
        self.entry = self.stack.container_entry(f"{self.project}-kafka-1")
        self.registry.clear(self.entry)
        self.running, self.identity, self.warning = True, ONE, ""
        self.targets: list[tuple[str, str]] = []
        self.stack.docker = self.docker
        # Round 8 (F3c): the planned stop goes through the gate's own stop, which reads the owner and sends by the module's launcher; both reach the stand-in.
        self.enterContext(mock.patch.object(self.module, "run_command", bare(lambda _program, words, **_: self.docker(*words))))

    def docker(self, *words: str, **_: Any) -> CompletedProcess[str]:
        if words[0] in ("stop", "start"):
            self.targets.append((words[0], words[-1]))
            self.running = words[0] == "start"
            return CompletedProcess(list(words), 0, "", "")
        if list(words) == run_registry.owner_words("container", self.entry.name):
            labels = {run_registry.COMPOSE_LABEL: self.project, run_registry.RUN_LABEL: self.registry.run}
            return CompletedProcess(list(words), 0, json.dumps({"Name": f"/{self.entry.name}", "Labels": labels}) + "\n", "")
        if words[0] == "inspect" and words[-1] in (self.entry.name, self.identity):
            state = f"{self.identity} {str(self.running).lower()}"
            healthy = " healthy" if words[2] == self.module.BROKER_HEALTH_FORMAT else ""
            return CompletedProcess(list(words), 0, f"{state}{healthy}\n", self.warning)
        return CompletedProcess(list(words), 1, "", "Error response from daemon: No such object\n")

    def test_the_broker_is_stopped_and_started_by_its_exact_registered_name_only(self) -> None:
        self.stack.stop_broker(60)
        self.stack.start_broker(5)
        self.assertEqual([("stop", self.entry.name), ("start", self.entry.name)], self.targets)

    def test_a_state_read_with_a_diagnostic_beside_it_stops_nothing(self) -> None:
        self.warning = self.WARNING
        self.identity = TWO
        with self.assertRaises(self.module.Blocked):
            self.stack.stop_broker(60)
        self.assertEqual([], self.targets)

    def test_a_broker_whose_name_the_run_did_not_launch_is_never_stopped(self) -> None:
        other = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="own_broker_other_"))), "0123abcd")
        self.stack.registry, self.stack.containers = other, {}
        self.stack.container_entry(f"{self.project}-kafka-1")
        with self.assertRaises(self.module.Blocked):
            self.stack.stop_broker(60)
        self.assertEqual([], self.targets)


if __name__ == "__main__":
    unittest.main()
