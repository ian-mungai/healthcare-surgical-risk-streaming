"""A planned stop of the replay service ends a long wait at once, saves the position and does not count as an attempt of the request.

Failure modes, each with its case: a SIGTERM during a pacing wait that is not noticed until the wait ends (the process is killed at the end of Compose's grace
period, so the request is counted as a start that did not end cleanly), a stop that is noticed but followed by one more send, a stop that leaves the position
unsaved, a stop that raises the start count, three stops that use up the attempts of a valid request, and a crash that is no longer counted.
The real signal is sent to a child process, so the handler, the pipe and the clock are the ones of the service. Kafka is not needed: the replay loop runs on
the in-memory stand-ins of ``replay_support``.

Every stop of a wait is sent only after the system wait of the flag has begun (``select``, after the flag was looked at), so only the pipe can end that wait
before its time, and the time is measured from the stop. The time that each system wait was given is kept, so a longer one fails on a machine of any speed.
"""

from __future__ import annotations

import contextlib
import json
import os
import select
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.manifest import build_manifest
from replay.events.run import Replayer, RunSettings
from replay.service import stopping
from replay.service.serve import Outcome, serve
from replay.service.stopping import StopFlag, SystemClock
from scripts.process import run_command
from tests.fast.replay_support import MemorySink, MemoryStore, RecordingSource, boundary_recordings, boundary_schedule, saved_state
from tests.fast.test_replay_serve import RECORD, REFERENCE, Clock

ROOT = Path(__file__).resolve().parents[2]
GRACE_SECONDS = 5.0
WATCHDOG_SECONDS = 120.0
# A pacing wait of at least this long is a long one: the slow run's waits are far longer.
LONG_WAIT_US = 5_000_000
# The longest system wait of the clock, written out so that a longer slice of the service fails here.
LONGEST_SLICE_SECONDS = 1.0
# The longest time for a wait to begin before the test stops it all the same, and fails.
ENTRY_SECONDS = 30.0
CHILD = """
import os, select, signal, sys, threading, time, types
from replay.service import stopping
from replay.service.stopping import StopFlag, SystemClock
flag = StopFlag()
clock = SystemClock(flag)
entered = threading.Event()
sent = []


def system_wait(*arguments):
    entered.set()
    return select.select(*arguments)


def send():
    if not entered.wait(60):
        os._exit(5)
    sent.append(time.monotonic())
    os.kill(os.getpid(), getattr(signal, sys.argv[1]))


stopping.select = types.SimpleNamespace(select=system_wait)
threading.Thread(target=send, daemon=True).start()
clock.wait_until(clock.now_us() + 300 * 1_000_000)
# The time from the signal to the end of the wait, so that the start of the process is not counted.
sys.exit(3 if not flag.is_set() else 4 if not sent or time.monotonic() - sent[0] >= float(sys.argv[2]) else 0)
"""


@contextlib.contextmanager
def system_waits(entered: Callable[[], None]) -> Iterator[list[float]]:
    """Keep the time that each system wait of a stop flag is given, in the list that this yields, and call ``entered`` as each one begins."""
    given: list[float] = []

    def system_wait(readers: list[int], writers: list[int], errors: list[int], seconds: float) -> Any:
        given.append(seconds)
        entered()
        return select.select(readers, writers, errors, seconds)

    with mock.patch.object(stopping, "select", SimpleNamespace(select=system_wait)):
        yield given


@contextlib.contextmanager
def kept_error(flag: StopFlag, errors: list[BaseException]) -> Iterator[None]:
    """Around what a helper thread does to stop ``flag``: an error is kept in ``errors`` for the test to fail on, and the flag is set all the same, with no
    method of the flag, so that no wait of the test goes on."""
    try:
        yield
    except BaseException as error:
        errors.append(error)
        flag.requested = True
        with contextlib.suppress(OSError):
            os.write(flag.writer, b"x")


def refuse_errors(errors: list[BaseException]) -> None:
    """Fail the test on an error that a helper thread kept."""
    if errors:
        raise AssertionError(f"a thread that stops the service failed: {errors[0]!r}") from errors[0]


@contextlib.contextmanager
def stop_when(flag: StopFlag, begun: threading.Event, seconds: float) -> Iterator[list[float]]:
    """Request the stop from another thread as soon as ``begun`` is set, and keep the time of that request in the list that this yields. When ``begun`` is not
    set within ``seconds``, the stop is requested all the same, so that the waits end, and the list stays empty. An error of that thread, and a thread that
    does not end, fail the test."""
    requested: list[float] = []
    errors: list[BaseException] = []
    over = threading.Event()

    def send() -> None:
        with kept_error(flag, errors):
            seen = begun.wait(seconds)
            if over.is_set():
                return
            if seen:
                requested.append(time.monotonic())
            flag.request()

    sender = threading.Thread(target=send, daemon=True)
    sender.start()
    try:
        yield requested
    finally:
        over.set()
        begun.set()
        sender.join(timeout=10)
        refuse_errors(errors)
        if sender.is_alive():
            raise AssertionError("the thread that requests the stop did not end")


class PacedClock(SystemClock):
    """The system clock, which says whether it is in a long pacing wait."""

    def __init__(self, stop: StopFlag, poll: Callable[[], None]) -> None:
        super().__init__(stop, poll)
        self.long = False

    def wait_until(self, wall_us: int) -> None:
        self.long = wall_us - self.now_us() > LONG_WAIT_US
        try:
            super().wait_until(wall_us)
        finally:
            self.long = False


class StopFlagTest(unittest.TestCase):
    def flag(self) -> StopFlag:
        flag = StopFlag(handle=False)
        self.addCleanup(flag.close)
        return flag

    def stopped_in_a_wait(self, flag: StopFlag, wait: Callable[[], object]) -> tuple[object, float, list[float]]:
        """Run ``wait`` and stop ``flag`` once a system wait of it has begun. Return what it gave, the seconds from the stop to its end and the time that each
        system wait was given."""
        begun = threading.Event()
        with system_waits(begun.set) as given, stop_when(flag, begun, ENTRY_SECONDS) as requested:
            found = wait()
            returned = time.monotonic()
        self.assertEqual(1, len(requested), "the stop was not sent inside a system wait")
        return found, returned - requested[0], given

    def test_a_wait_runs_to_its_end_when_nothing_stops_it_and_a_set_flag_returns_at_once(self) -> None:
        flag = self.flag()
        with system_waits(lambda: None) as given:
            started = time.monotonic()
            self.assertFalse(flag.wait(0.2))
            self.assertGreaterEqual(time.monotonic() - started, 0.15)
            self.assertEqual([0.2], given)
            flag.request()
            started = time.monotonic()
            self.assertTrue(flag.wait(60))
            self.assertTrue(flag.wait(60))
            self.assertLess(time.monotonic() - started, 1)
            self.assertEqual([0.2], given, "a set flag began a system wait")

    def test_a_stop_from_another_thread_ends_a_long_wait_of_the_flag_at_once(self) -> None:
        flag = self.flag()
        found, after_stop, given = self.stopped_in_a_wait(flag, lambda: flag.wait(30))
        self.assertTrue(found)
        self.assertLess(after_stop, 1)
        self.assertEqual([30], given)

    def test_a_stop_from_another_thread_ends_a_long_wait_of_the_system_clock_within_a_second(self) -> None:
        flag = self.flag()
        clock = SystemClock(flag)
        _, after_stop, given = self.stopped_in_a_wait(flag, lambda: clock.wait_until(clock.now_us() + 300 * 1_000_000))
        self.assertLess(after_stop, 1)
        # Each wait is a whole slice. A stop that comes late on a loaded machine finds a second one begun.
        self.assertEqual({LONGEST_SLICE_SECONDS}, set(given))
        self.assertTrue(flag.is_set())

    def test_the_clock_polls_during_a_wait_and_a_target_in_the_past_returns_at_once(self) -> None:
        flag = self.flag()
        polls: list[int] = []
        clock = SystemClock(flag, lambda: polls.append(1))
        with system_waits(lambda: None) as given:
            started = time.monotonic()
            clock.wait_until(clock.now_us() + 1_300_000)
            self.assertGreaterEqual(time.monotonic() - started, 1.2)
            self.assertGreaterEqual(len(polls), 1)
            # At most one slice, shorter when the wait starts late, then no more than what is left of the 1.3 seconds in each wait.
            self.assertLessEqual(given[0], LONGEST_SLICE_SECONDS)
            self.assertTrue(all(seconds <= 0.3 for seconds in given[1:]), f"a wait after the first slice was longer than what was left: {given}")
            waited = len(given)
            clock.wait_until(clock.now_us() - 1)
            self.assertEqual(waited, len(given), "a target in the past began a system wait")

    def test_a_real_sigterm_or_sigint_during_a_300_second_wait_ends_the_process_within_five_seconds(self) -> None:
        for name in ("SIGTERM", "SIGINT"):
            with self.subTest(signal=name):
                environment = {**os.environ, "PYTHONPATH": str(ROOT)}
                result = run_command(sys.executable, ["-c", CHILD, name, str(GRACE_SECONDS)], timeout=120, cwd=ROOT, env=environment)
                self.assertEqual((0, ""), (result.returncode, result.stderr))


class StoppedWaitLoopTest(unittest.TestCase):
    """The replay loop and the service loop over a real ``StopFlag`` and ``SystemClock``: a stop during a long pacing wait."""

    OPTIONS = {"rooms": 2, "window_us": 40_000_000}
    SLOW = RunSettings(speed=0.01, checkpoint_every=1000, idle_checkpoint_us=10**12)
    FAST = RunSettings(speed=1000.0, checkpoint_every=5, idle_checkpoint_us=10**12)

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="replay_stopping_")
        self.addCleanup(folder.cleanup)
        self.inbox = Path(folder.name) / "inbox"
        self.inbox.mkdir()
        self.state = Path(folder.name)
        self.health = self.state / "health.json"
        (self.inbox / "a.json").write_text(json.dumps(RECORD))
        (self.inbox / "a.reference").write_text(REFERENCE)
        self.sink, self.store = MemorySink(), MemoryStore()
        self.frozen = boundary_schedule(**self.OPTIONS)

    def start(self, settings: RunSettings, stop_in_wait: bool) -> tuple[float, int]:
        """One start of the service: serve the inbox once, with a stop requested, when ``stop_in_wait`` says so, inside the first system wait of a long pacing
        wait. Return the time from that request to the service's return (0 with no request) and the count of runs. A start that did not end within
        ``WATCHDOG_SECONDS`` is stopped and fails the test."""
        flag = StopFlag(handle=False)
        self.addCleanup(flag.close)
        results: list[Outcome] = []
        clocks: list[PacedClock] = []
        begun = threading.Event()
        forced: list[bool] = []
        errors: list[BaseException] = []

        def run_request(path: Path, beat: Callable[[], None]) -> Outcome:
            clocks.append(PacedClock(flag, beat))
            replayer = Replayer(self.frozen, settings, RecordingSource(boundary_recordings()), self.sink, self.store, clocks[-1], flag.is_set)
            result = replayer.run()
            outcome = Outcome("finished", 0) if result.finished else Outcome("stopped", 2)
            results.append(outcome)
            return outcome

        def entered() -> None:
            if clocks and clocks[-1].long:
                begun.set()

        def force() -> None:
            forced.append(True)
            with kept_error(flag, errors):
                flag.request()

        watchdog = threading.Timer(WATCHDOG_SECONDS, force)
        watchdog.daemon = True
        self.addCleanup(watchdog.cancel)
        watchdog.start()
        sleep = flag.wait if stop_in_wait else lambda seconds: flag.request()
        no_request: list[float] = []
        stopper: contextlib.AbstractContextManager[list[float]] = contextlib.nullcontext(no_request)
        if stop_in_wait:
            stopper = stop_when(flag, begun, WATCHDOG_SECONDS)
        with system_waits(entered) as given, stopper as requested:
            serve(self.inbox, self.state, run_request, flag.is_set, Clock(), sleep, 60.0)
            returned = time.monotonic()
        watchdog.cancel()
        refuse_errors(errors)
        self.assertEqual([], forced, "only the watchdog stopped the service")
        self.assertTrue(all(seconds <= LONGEST_SLICE_SECONDS for seconds in given), "a system wait of the service was longer than a slice")
        if not stop_in_wait:
            return 0.0, len(results)
        self.assertEqual(1, len(requested), "no stop was sent inside a long pacing wait")
        return returned - requested[0], len(results)

    def attempts(self) -> str:
        return (self.inbox / "a.attempts").read_text().strip()

    def test_a_stop_during_a_long_pacing_wait_returns_within_five_seconds_with_the_position_saved_and_the_count_unchanged(self) -> None:
        elapsed, _ = self.start(self.SLOW, stop_in_wait=True)
        self.assertLess(elapsed, GRACE_SECONDS)
        state = saved_state(self.store)
        self.assertFalse(state.finished)
        self.assertGreaterEqual(len(self.sink.sent), 1)
        self.assertEqual(len(self.sink.sent), self.sink.acknowledged)
        self.assertEqual("0", self.attempts())
        self.assertTrue((self.inbox / "a.json").is_file())
        self.assertFalse((self.inbox / "done").exists())

    def test_three_stops_during_a_wait_then_a_fourth_start_replays_normally_and_finishes(self) -> None:
        for number in (1, 2, 3):
            with self.subTest(stop=number):
                elapsed, _ = self.start(self.SLOW, stop_in_wait=True)
                self.assertLess(elapsed, GRACE_SECONDS)
                self.assertEqual("0", self.attempts())
        self.start(self.FAST, stop_in_wait=False)
        self.assertTrue(saved_state(self.store).finished)
        self.assertTrue((self.inbox / "done" / "a.json").is_file())
        self.assertEqual("finished", json.loads((self.inbox / "results" / "a.json").read_text())["outcome"])
        expected = set(build_manifest(self.frozen, boundary_recordings()).events)
        self.assertEqual(expected, {event.event_id for event in self.sink.sent})

    def test_a_crash_is_still_counted_and_three_crashes_fail_the_request_on_the_fourth_start(self) -> None:
        class Crash(RuntimeError):
            pass

        def crashing(path: Path, beat: Callable[[], None]) -> Outcome:
            raise Crash("killed")

        stop = [False]
        for count in (1, 2, 3):
            stop[0] = False
            with self.assertRaises(Crash):
                serve(self.inbox, self.state, crashing, lambda: stop[0], Clock(), lambda seconds: None, 1.0)
            self.assertEqual(str(count), self.attempts())
        ran: list[str] = []
        calls = iter([False, True])

        def never_run(path: Path, beat: Callable[[], None]) -> Outcome:
            ran.append(path.name)
            return Outcome("finished", 0)

        serve(self.inbox, self.state, never_run, lambda: next(calls), Clock(), lambda seconds: None, 1.0)
        self.assertEqual([], ran)
        result = json.loads((self.inbox / "results" / "a.json").read_text())
        self.assertEqual(("failed", 2, "replay_request_stopped_service"), (result["outcome"], result["exit_code"], result["error"]))


if __name__ == "__main__":
    unittest.main()
