"""The Dagster runner leaves nothing behind and records the truth when a run is stopped, when a change goes unconfirmed and when a deadline is short.

The runner stays untracked, so each test skips when it is not on this machine. The stand-in of ``tests/fast/dagster_state_support.py`` answers for the stack.

Failure modes covered here:

- A stop signal at any line of a run leaves the schedule running or a marker in place, saves no record, or leaves a record that says pass beside an
  interrupted exit. This includes the entry of a clean-up, the step before the record and the flush of the printed result.
- SIGTERM or SIGHUP ends the run without the clean-up and the record that SIGINT gets.
- A change is made and nothing says that it must be undone. A start or a marker whose reply is lost takes effect after the clean-up read a clean state,
  or never shows and counts as undone.
- A tick or a run from before Dagster confirmed the start passes the start.
- A second run for the marker lands after the last listing, from an evaluation that was in flight, or an evaluation never settles.
- A reply that is sent slowly outlasts the deadline of the whole exchange and counts, a call or a sleep goes on past the deadline, or a call gets more
  than the time that is left.
- A file that only looks like the runner's marker is removed, the runner's marker carries no proof of who wrote it, or a file that replaced the marker is
  removed.
- The write overwrites a file that is already under the marker's name or its unfinished name, also one of the same token that an interrupted earlier run left,
  or the removal deletes a file at either name that the run's own write did not prove it made.
- The fresh deploy gate fails and the later cases run.
"""

from __future__ import annotations

import errno
import http.client
import signal
import socket
import sys
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from types import FrameType, SimpleNamespace
from typing import Any
from unittest import mock

from tests.fast import run_registry
from tests.fast.dagster_state_support import (
    INBOX,
    MARKER,
    OWNER,
    RUN,
    SCHEDULE,
    SCHEDULE_TAG,
    SENSOR,
    SENSOR_TAG,
    STATE_UNVERIFIED,
    UNVERIFIED,
    Clock,
    Dagster,
    RunnerCase,
    case_of,
    flags_of,
    unhandled,
)
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.launch_stand_in import launched_in_launch
from tests.fast.runner_import import ABSENT, present


class SignalAtLine:
    """A trace that sends SIGINT once, just before one line runs: ``target`` is the line's function and number, and None only lists the lines reached."""

    def __init__(self, files: set[str], target: tuple[str, int] | None) -> None:
        self.files, self.target = files, target
        self.reached: dict[tuple[str, int], None] = {}
        self.sent = False

    def __call__(self, frame: FrameType, event: str, argument: Any) -> Any:
        # A signal handler is not a line of the run, and the restore of the handlers comes after the record is final.
        if frame.f_code.co_filename not in self.files or frame.f_code.co_name in ("note", "stop_signals"):
            return None
        if event == "line":
            key = (frame.f_code.co_qualname, frame.f_lineno)
            self.reached.setdefault(key)
            if key == self.target and not self.sent:
                self.sent = True
                signal.raise_signal(signal.SIGINT)
        return self


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class EveryLine(RunnerCase):
    def one_run(self, case: str, trace: SignalAtLine) -> tuple[int | str, list[dict[str, Any]], Dagster]:
        clock = Clock()
        dagster = Dagster(clock)
        previous = sys.gettrace()
        with mock.patch.object(self.runner, "time", clock):
            sys.settrace(trace)
            try:
                result, saved = self.main_run(dagster, "host", case)
            finally:
                sys.settrace(previous)
        clock.sleep(10)
        return result, saved, dagster

    def broken_at(self, case: str, line: tuple[str, int]) -> list[str]:
        # The runner's own lines: the shared save and finalization have their own tests (tests/fast/test_run_minimal.py).
        files = {self.runner.__file__}
        trace = SignalAtLine(files, line)
        try:
            result, saved, dagster = self.one_run(case, trace)
        except BaseException as error:
            return [f"{line}: the run raised {type(error).__name__}"]
        finally:
            signal.signal(signal.SIGINT, signal.default_int_handler)
        found = []
        if dagster.status[SCHEDULE] != "STOPPED":
            found.append("the schedule is left running")
        if any(RUN in name for name in dagster.inbox):
            found.append("a marker is left")
        changed = bool(dagster.starts or dagster.contents)
        if (changed or dagster.timeouts) and len(saved) != 1:
            found.append(f"{len(saved)} records saved")
        if saved and saved[-1]["outcome"] == "pass" and result != 0:
            found.append(f"the record says pass and the run ends with {result}")
        if saved and trace.sent and saved[-1]["outcome"] != UNVERIFIED:
            found.append(f"the run was stopped and the record says {saved[-1]['outcome']}")
        return [f"{line}: {text}" for text in found]

    def check_every_line(self, case: str) -> None:
        listing = SignalAtLine({self.runner.__file__}, None)
        result, _, _ = self.one_run(case, listing)
        self.assertEqual(0, result)
        self.assertGreater(len(listing.reached), 80)
        broken = [text for line in listing.reached for text in self.broken_at(case, line)]
        self.assertEqual([], broken[:12], f"{len(broken)} broken rules over {len(listing.reached)} lines")

    def test_a_signal_at_any_line_of_the_schedule_run_leaves_it_clean_and_truthfully_recorded(self) -> None:
        self.check_every_line("schedule")

    def test_a_signal_at_any_line_of_the_sensor_run_leaves_it_clean_and_truthfully_recorded(self) -> None:
        self.check_every_line("sensor")


class SignalDuringCaseOf(Dagster):
    """One stop signal arrives while the runner polls for the run of the started schedule."""

    number = signal.SIGTERM
    sent = False

    def answer(self, query: str) -> dict[str, Any]:
        if self.starts and "scheduleOrError" in query and not self.sent:
            self.sent = True
            signal.raise_signal(self.number)
        return super().answer(query)


class HangUp(SignalDuringCaseOf):
    number = signal.SIGHUP


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class StopSignals(RunnerCase):
    def assert_stopped_clean_and_recorded(self, world: type[SignalDuringCaseOf], code: int) -> None:
        dagster = world(self.clock)
        result, saved = self.main_run(dagster, "host", "schedule")
        self.assertEqual(code, result)
        self.assertTrue(dagster.sent)
        self.assert_left_clean(dagster)
        self.assertEqual([UNVERIFIED], [record["outcome"] for record in saved])
        self.assertTrue(case_of(saved, "schedule left stopped")["passed"])
        self.assertFalse(case_of(saved, STATE_UNVERIFIED)["passed"])
        self.assertLess(dagster.starts, 2, "the run went on after the signal")

    def test_a_sigterm_takes_the_same_bounded_stop_path(self) -> None:
        self.assert_stopped_clean_and_recorded(SignalDuringCaseOf, 1)
        self.assertIs(signal.getsignal(signal.SIGTERM), unhandled)

    def test_a_sighup_takes_the_same_bounded_stop_path(self) -> None:
        self.assert_stopped_clean_and_recorded(HangUp, 1)


class LostStartReply(Dagster):
    """The reply to one start is lost, by default the last one before the clean-up, and that start takes effect ``lands_after`` seconds later, or never."""

    lands_after: float | None = 5
    lost = 1
    lands_at: float | None = None
    interrupted_too = False

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if "startSchedule" in body and self.starts == self.lost:
            # The start's SSH process started and its reply is lost.
            launched_in_launch()
            self.starts += 1
            self.lands_at = None if self.lands_after is None else self.clock.now + self.lands_after
            if self.interrupted_too:
                signal.raise_signal(signal.SIGINT)
            return 503, ""
        return super().http(port, path, body, timeout)

    def tick(self) -> None:
        if self.lands_at is not None and self.clock.now >= self.lands_at:
            self.lands_at = None
            self.status[SCHEDULE] = "RUNNING"
        super().tick()


class LostFirstStartReplyAndSignal(LostStartReply):
    interrupted_too = True
    lost = 0


class FirstStartLandsLate(LostStartReply):
    """The first start's reply is lost, and that start takes effect long after the case could have sent and had confirmed another one."""

    lands_after = 400
    lost = 0


class StartNeverSeen(LostStartReply):
    lands_after = None


class LostMarkerWrite(Dagster):
    """The command that makes the marker gets no reply, and the file never shows."""

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[-3:-1] == ["sh", "-c"] and "set -C" in args[-1] or "touch" in args:
            launched_in_launch()
            return 255, "TimeoutExpired"
        return super().run(args, **options)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class UnconfirmedChanges(RunnerCase):
    def test_a_start_whose_reply_is_lost_is_undone_after_it_takes_effect(self) -> None:
        for world in (LostStartReply, LostFirstStartReplyAndSignal):
            with self.subTest(world=world.__name__):
                dagster = world(self.clock)
                _, saved = self.main_run(dagster, "host", "schedule")
                self.clock.sleep(30)
                self.assertEqual("STOPPED", dagster.status[SCHEDULE], "the start took effect after the clean-up")
                self.assertTrue(case_of(saved, "schedule left stopped")["passed"])

    def assert_unresolved(self, saved: list[dict[str, Any]], restore: str) -> None:
        self.assertFalse(case_of(saved, restore)["passed"])
        self.assertFalse(case_of(saved, "a change that the run sent is unresolved")["passed"])

    def test_a_start_that_is_never_seen_to_take_effect_is_reported_unresolved(self) -> None:
        dagster = StartNeverSeen(self.clock)
        result, saved = self.main_run(dagster, "host", "schedule")
        self.assertEqual(1, result)
        self.assert_unresolved(saved, "schedule left stopped")
        self.assertLess(self.clock.now - 1_800_000_000, 600)

    def test_no_later_start_is_sent_over_an_unconfirmed_one_and_hides_it(self) -> None:
        dagster = FirstStartLandsLate(self.clock)
        _, saved = self.main_run(dagster, "host", "schedule")
        self.assertEqual(1, dagster.starts, "a second start was sent while the first one could still take effect")
        self.assert_unresolved(saved, "schedule left stopped")
        self.assertTrue(flags_of(saved, "schedule started again")["no start was sent, because it could prove nothing or hide an earlier one"])

    def test_a_marker_whose_write_is_never_seen_is_reported_unresolved(self) -> None:
        result, saved = self.main_run(LostMarkerWrite(self.clock), "host", "sensor")
        self.assertEqual(1, result)
        self.assert_unresolved(saved, "sensor marker removed")


class TickBeforeTheStartTakesEffect(Dagster):
    """While a start is on its way, and before it takes effect, a tick mints a run."""

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock, schedule_fires=False)

    def answer(self, query: str) -> dict[str, Any]:
        if "startSchedule" in query:
            run_id = self.add({SCHEDULE_TAG: SCHEDULE}, self.clock.now)
            self.add_tick(self.schedule_ticks, "SUCCESS", self.clock.now, runs=(run_id,))
            self.clock.now += 1
        return super().answer(query)


class InFlightAtTheRemoval(Dagster):
    """As the marker is first removed, an evaluation that saw it is in flight. It ends 4 seconds later with a second run for the marker, or never."""

    ends = True
    ends_at: float | None = None
    marker = ""

    def remove_files(self, names: list[str]) -> tuple[int, str]:
        if not self.marker and self.run_keys:
            self.marker = names[0]
            self.add_tick(self.sensor_ticks, "STARTED", self.clock.now - 0.001)
            self.ends_at = self.clock.now + 4 if self.ends else None
        return super().remove_files(names)

    def tick(self) -> None:
        super().tick()
        if self.ends_at is not None and self.clock.now >= self.ends_at:
            self.ends_at = None
            run_id = self.add({SENSOR_TAG: SENSOR, "marker": self.marker}, self.clock.now)
            started = next(tick for tick in self.sensor_ticks if tick["status"] == "STARTED")
            started.update(status="SUCCESS", runIds=[run_id])


class NeverSettles(InFlightAtTheRemoval):
    ends = False


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class Windows(RunnerCase):
    def test_a_tick_from_before_the_start_was_confirmed_passes_no_start(self) -> None:
        stack, _ = self.stack(TickBeforeTheStartTakesEffect)
        self.runner.schedule(stack)
        self.assertFalse(self.passed(stack, "schedule fires"))
        self.assertFalse(self.passed(stack, "schedule started again"))

    def test_a_second_run_from_an_evaluation_in_flight_at_the_end_of_the_window_is_found(self) -> None:
        stack, dagster = self.stack(InFlightAtTheRemoval)
        self.runner.sensor(stack)
        self.assertTrue(dagster.marker)
        self.assertEqual(2, sum(run["tags"].get("marker") == dagster.marker for run in dagster.history))
        self.assertFalse(self.passed(stack, "sensor on the same marker file"))
        self.assert_left_clean(dagster)

    def test_an_evaluation_that_never_settles_fails_the_repeat_case_within_its_deadline(self) -> None:
        stack, dagster = self.stack(NeverSettles)
        before = self.clock.now
        self.runner.sensor(stack)
        self.assertFalse(self.passed(stack, "sensor on the same marker file"))
        self.assertLess(self.clock.now - before, 400)
        self.assert_left_clean(dagster)


class Served(threading.Thread):
    """The thread of a loopback server, which keeps what it raised: a server that failed must not pass for a reply that is slow."""

    failure: BaseException | None = None

    def __init__(self, serve: Callable[[], None]) -> None:
        super().__init__(daemon=True)
        self.serve = serve

    def run(self) -> None:
        try:
            self.serve()
        except BaseException as error:
            self.failure = error

    def finished(self) -> None:
        self.join(30)
        if self.is_alive() or self.failure is not None:
            raise AssertionError(f"the loopback server did not end cleanly: {self.failure!r}")


# What a send raises once the client cut the connection; macOS can answer EPROTOTYPE while the connection closes.
CLIENT_GONE = (errno.EPIPE, errno.ECONNRESET, errno.ECONNABORTED, errno.EPROTOTYPE)


def trickle(framing: str, payload: bytes, pieces: int, gap: float) -> tuple[int, Served]:
    """A loopback server for one request, which sends its reply in pieces with a gap before each: its port and its thread."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    # The wait for the request covers the start of a helper's own process, which no test bounds.
    listener.settimeout(60)

    def serve() -> None:
        with listener, listener.accept()[0] as wire:
            wire.settimeout(5)
            # The whole request is read before the answer: bytes that stay unread would turn the close into a reset.
            request = b""
            while b"\r\n\r\n" not in request or not request.endswith(b"{}"):
                piece = wire.recv(65536)
                if not piece:
                    break
                request += piece
            fields = "Content-Type: application/json\r\nConnection: close\r\n"
            fields += f"Content-Length: {len(payload)}\r\n" if framing == "length" else ""
            try:
                wire.sendall(f"HTTP/1.1 200 OK\r\n{fields}\r\n".encode())
                step = -(-len(payload) // pieces)
                for offset in range(0, len(payload), step):
                    time.sleep(gap)
                    wire.sendall(payload[offset : offset + step])
            except OSError as error:
                if error.errno not in CLIENT_GONE:
                    raise

    thread = Served(serve)
    thread.start()
    return int(listener.getsockname()[1]), thread


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class WholeExchange(unittest.TestCase):
    """The real clock and a real loopback connection."""

    def setUp(self) -> None:
        self.runner: Any = RunnerCase.runner_module()
        self.local = self.runner.Local(Path("."), Path("."), "offline", gate_record())

    def cut_off(self, port: int, seconds: float) -> tuple[list[float | None], float, float]:
        """One exchange that must pass its deadline: the limit of its connect, the time that its timer was given and how long the exchange went on. The
        exchange sets its deadline first, before the connect, and starts no program, so that time is taken from the call."""
        armed: list[float] = []
        connects: list[float | None] = []
        real_connect = http.client.HTTPConnection.connect

        class Armed(threading.Timer):
            def start(timer) -> None:
                armed.append(timer.interval)
                super().start()

        def connect(connection: http.client.HTTPConnection) -> None:
            connects.append(connection.timeout)
            real_connect(connection)

        timers = SimpleNamespace(Timer=Armed, Event=threading.Event)
        with (
            mock.patch.object(self.runner, "threading", timers),
            mock.patch.object(http.client.HTTPConnection, "connect", connect),
            self.assertRaises(TimeoutError),
        ):
            began = time.monotonic()
            self.local.http(port, "/graphql", "{}", timeout=seconds)
        ended = time.monotonic()
        [interval] = armed
        return connects, interval, ended - began

    def test_a_reply_sent_slowly_cannot_outlast_the_deadline_of_the_whole_exchange(self) -> None:
        for framing in ("length", "close"):
            with self.subTest(framing=framing):
                # Sent to its end, this reply takes a minute.
                port, thread = trickle(framing, b'{"data": 1}' * 60, 600, 0.1)
                connects, interval, took = self.cut_off(port, 2.0)
                thread.finished()
                self.assertEqual([2.0], connects)
                self.assertLessEqual(interval, 2.0)
                # The connect is inside this time: an exchange of twice its budget, in its connect or after it, ends later than this.
                self.assertLess(took, 3.5, "the exchange outlasted its deadline")
                # The same exchange inside its deadline still arrives whole.
                port, thread = trickle(framing, b'{"data": 1}', 3, 0.01)
                self.assertEqual((200, '{"data": 1}'), self.local.http(port, "/graphql", "{}", timeout=30))
                thread.finished()


class SlowPoll(Dagster):
    """Near the end of the poll's budget a tick listing takes 4 seconds. Every call is noted with the time it began and the time it got."""

    first: float | None = None

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock, schedule_fires=False)
        self.calls: list[tuple[float, float | None]] = []

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if self.starts:
            self.first = self.clock.now if self.first is None else self.first
            self.calls.append((self.clock.now - self.first, timeout))
            if "scheduleOrError" in body and self.clock.now - self.first >= 197:
                self.clock.now += 4
        return super().http(port, path, body, timeout)


class SlowFirstListing(Dagster):
    """The first listing of the inbox takes 61 seconds."""

    def __init__(self, clock: Clock, **settings: Any) -> None:
        super().__init__(clock, **settings)
        self.inbox_calls = 0

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if "exec" in args:
            self.inbox_calls += 1
            if self.inbox_calls == 1:
                self.clock.now += 61
        return super().run(args, **options)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class OneDeadline(RunnerCase):
    def test_no_call_is_made_after_the_deadline_of_a_poll_and_each_gets_what_is_left(self) -> None:
        stack, dagster = self.stack(SlowPoll)
        stack.wait_for(1, lambda: None)
        dagster.starts = 1
        began = self.clock.now

        def poll() -> Any:
            return stack.schedule_ticks() and stack.runs()

        dagster.add_tick(dagster.schedule_ticks, "SUCCESS", began)
        self.assertIsNone(stack.wait_for(200, lambda: poll() and None))
        late = [(at, budget) for at, budget in dagster.calls if at >= 200 or budget is None or budget > 200 - at + 0.001]
        self.assertEqual([], late)

    def test_a_poll_never_sleeps_past_its_deadline(self) -> None:
        stack, _ = self.stack()
        began = self.clock.now
        self.assertIsNone(stack.wait_for(10, lambda: None))
        self.assertAlmostEqual(10, self.clock.now - began, places=3)

    def test_no_command_follows_the_deadline_of_the_marker_removal(self) -> None:
        stack, dagster = self.stack(SlowFirstListing, owned=(MARKER,))
        entry = stack.registry.add(run_registry.OBJECT, f"{INBOX}/{MARKER}")
        unfinished = stack.registry.add(run_registry.OBJECT, f"{INBOX}/.{MARKER}.part")
        self.assertFalse(self.runner.remove_own_marker(stack, MARKER, entry, unfinished))
        self.assertEqual(1, dagster.inbox_calls)
        self.assertIn(MARKER, dagster.inbox)


class ReplacedMarker(Dagster):
    """After the sensor has launched its run, someone else's file takes the marker's place."""

    replaced = ""

    def evaluate_sensor(self) -> None:
        super().evaluate_sensor()
        if self.run_keys and not self.replaced and self.inbox:
            self.replaced = next(iter(self.inbox))
            self.contents[self.replaced] = "an operator wrote this\n"


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class MarkerOwnership(RunnerCase):
    def test_a_probe_named_file_without_the_runners_token_is_reported_and_left(self) -> None:
        stack, dagster = self.stack(inbox=("probe_deadcafe.marker",))
        self.runner.sensor(stack)
        self.assertIn("probe_deadcafe.marker", dagster.inbox, "an operator's file was removed")
        self.assertEqual(["sensor marker left by an earlier run"], self.failed(stack))
        self.assertFalse(self.flags(stack, "sensor marker left by an earlier run")["it holds no file with a marker's name"])
        self.assertEqual(1, len(stack.record.observations))
        self.assertEqual([], stack.registry.entries())

    def test_the_runner_writes_its_ownership_token_into_its_marker(self) -> None:
        written: dict[str, str] = {}

        class Reading(Dagster):
            def evaluate_sensor(self) -> None:
                written.update(self.contents)
                super().evaluate_sensor()

        stack, _ = self.stack(Reading)
        self.runner.sensor(stack)
        [(name, content)] = written.items()
        self.assertEqual(f"{OWNER} {name}\n", content)

    def test_a_file_that_replaced_the_marker_is_left_and_fails_the_cleanup(self) -> None:
        stack, dagster = self.stack(ReplacedMarker)
        self.runner.sensor(stack)
        self.assertIn(dagster.replaced, dagster.inbox, "a file that the runner did not write was removed")
        self.assertIn("sensor marker removed", self.failed(stack))


PART = f".{MARKER}.part"
EARLIER = "an interrupted earlier run wrote this\n"


class AFileJustBeforeTheWrite(Dagster):
    """As the write is sent, a file is already at ``planted``, which the check before the write did not see."""

    planted = PART

    def write_script(self, script: str) -> tuple[int, str]:
        self.inbox[self.planted] = self.clock.now - 1000
        self.contents[self.planted] = EARLIER
        return super().write_script(script)


class AMarkerJustBeforeTheWrite(AFileJustBeforeTheWrite):
    planted = MARKER


class AnUnfinishedFileAfterTheWrite(Dagster):
    """After the sensor has launched its run, so after the write removed its unfinished name, a file appears there that holds ``held``."""

    held = ""
    appeared = False

    def evaluate_sensor(self) -> None:
        super().evaluate_sensor()
        if self.run_keys and not self.appeared:
            self.appeared = True
            self.inbox[PART] = self.clock.now
            self.contents[PART] = self.held


class TheWriteAnswersFive(Dagster):
    """The write links the marker and then cannot remove the unfinished name, which it reports with its own exit code."""

    def write_script(self, script: str) -> tuple[int, str]:
        code, output = super().write_script(script)
        self.inbox[PART] = self.clock.now
        self.contents[PART] = self.contents[MARKER]
        return 5, output


class TheWriteReplyIsLost(Dagster):
    """The write runs whole, and its reply is lost."""

    def write_script(self, script: str) -> tuple[int, str]:
        super().write_script(script)
        return 255, "TimeoutExpired"


def marker_entries(entries: list[run_registry.Entry]) -> list[run_registry.Entry]:
    """The registry entries of the marker's names; the sensor case registers its probe run too."""
    return [entry for entry in entries if entry.name.startswith(f"{INBOX}/")]


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class TwoMarkerNames(RunnerCase):
    def test_an_unfinished_file_of_the_same_token_from_an_earlier_run_stays_and_nothing_is_written(self) -> None:
        for held in (EARLIER, f"{OWNER} {MARKER}\n"):
            with self.subTest(held=held):
                stack, dagster = self.stack()
                dagster.inbox[PART], dagster.contents[PART] = self.clock.now - 5000, held
                self.runner.sensor(stack)
                self.assertEqual(["sensor marker left by an earlier run"], self.failed(stack))
                self.assertEqual(({PART: held}, []), (dagster.contents, stack.registry.entries()))

    def test_a_write_overwrites_no_file_at_either_name_and_removes_none_that_it_did_not_make(self) -> None:
        for world, planted in ((AFileJustBeforeTheWrite, PART), (AMarkerJustBeforeTheWrite, MARKER)):
            with self.subTest(planted=planted):
                stack, dagster = self.stack(world)
                self.runner.sensor(stack)
                self.assertEqual(EARLIER, dagster.contents.get(planted), "the earlier file was overwritten or removed")
                self.assertEqual({planted}, set(dagster.inbox), "a file that the run made is left")
                self.assertIn("sensor marker removed", self.failed(stack))
                self.assertFalse(self.passed(stack, "sensor on its condition"))

    def test_a_file_that_appears_at_the_unfinished_name_after_the_write_is_left_and_fails_the_cleanup(self) -> None:
        for held in (EARLIER, f"{OWNER} {MARKER}\n"):
            with self.subTest(held=held):
                stack, dagster = self.stack(type("Appearing", (AnUnfinishedFileAfterTheWrite,), {"held": held}))
                self.runner.sensor(stack)
                self.assertEqual({PART: held}, dagster.contents)
                self.assertIn("sensor marker removed", self.failed(stack))

    def test_both_names_are_registered_and_each_ends_resolved_on_a_run_that_passes(self) -> None:
        for world in (Dagster, TheWriteAnswersFive):
            with self.subTest(world=world.__name__):
                stack, dagster = self.stack(world)
                self.runner.sensor(stack)
                self.assertEqual({f"{INBOX}/{MARKER}", f"{INBOX}/{PART}"}, {entry.name for entry in marker_entries(stack.registry.entries())})
                self.assertEqual([], marker_entries(stack.registry.unresolved()))
                self.assertEqual({}, dagster.contents)

    def test_a_write_whose_reply_is_lost_after_it_ran_leaves_no_name_unresolved(self) -> None:
        stack, dagster = self.stack(TheWriteReplyIsLost)
        self.runner.sensor(stack)
        self.assertEqual(([], {}), (marker_entries(stack.registry.unresolved()), dagster.contents))

    def test_the_shared_cleaner_removes_each_registered_name_only_while_it_holds_the_runs_token(self) -> None:
        stack, dagster = self.stack()
        for name, held in ((MARKER, f"{OWNER} {MARKER}\n"), (PART, f"{OWNER} {MARKER}\n")):
            dagster.inbox[name], dagster.contents[name] = self.clock.now, held
        markers = self.runner.Markers(stack)
        self.assertTrue(markers.held(f"{INBOX}/{PART}"))
        self.assertTrue(markers.delete(f"{INBOX}/{PART}"))
        dagster.contents[MARKER] = EARLIER
        self.assertFalse(markers.delete(f"{INBOX}/{MARKER}"))
        self.assertEqual({MARKER: EARLIER}, dagster.contents)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class GateStopsTheRun(RunnerCase):
    def test_no_later_case_runs_after_the_fresh_deploy_gate_fails(self) -> None:
        dagster = Dagster(self.clock, status="RUNNING")
        result, saved = self.main_run(dagster, "host-fresh", "schedule,sensor")
        self.assertEqual(1, result)
        cases = [item["case"] for item in saved[0]["observations"]]
        later = "later cases after the fresh deploy gate"
        self.assertEqual(["the development data check", "deployed services", "schedule stopped at the start", later], cases[:4])
        self.assertEqual([], [case for case in cases if case.startswith("sensor")])
        self.assertFalse(case_of(saved, later)["passed"])
        self.assertEqual({}, dagster.contents)


if __name__ == "__main__":
    unittest.main()
