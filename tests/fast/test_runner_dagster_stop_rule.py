"""The Dagster runner's stop rule, and the evidence it needs before it says that a change is undone.

After SIGINT, SIGTERM or SIGHUP the shared stop rule (``tests.fast.run_save``) starts no further command but a clean-up's; each change that the
runner sent is undone once, and the record says that the stack's state is unverified, with the kinds of change that are pending or unconfirmed. The
runner stays untracked, so each test skips when it is not on this machine. The stand-in of ``tests/fast/dagster_state_support.py`` answers for the
stack.

Failure modes covered here:

- A case's restore cannot be written to the teardown journal, the finalization uses a fresh teardown that knows of no failure, and the run saves pass.
- After a journal line that cannot be written, a later case, restore or teardown step still changes something that no journal would name.
- A command or request that is no clean-up is sent after a stop, also one that does not go through the stack's calls.
- A stopped run records pass, or a plain "interrupted" that reads as a known state.
- A stop whose reply never came is not named in the record.
- A start is sent after a stop of the schedule that was never confirmed.
- A clean-up sends the same undo again and again.
- The code location is started although its stop was never confirmed, so that the stop can still take effect after it.
- A removal of the marker counts after a listing that failed, on a second listing that still shows it.
- A file's content reaches the log or the record, or the ownership check answers anything but match, mismatch or unreadable.
- The sensor's deadline starts only after the marker's write, so that a slow write gives the sensor more time.
- The request that the host's own helper sends outlasts its deadline because the reply arrives slowly.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import secrets
import signal
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.process import run_command
from tests.fast import run_minimal, run_registry, run_save
from tests.fast.dagster_state_support import (
    INBOX,
    OWNER,
    SENSOR,
    SENSOR_TAG,
    STATE_UNVERIFIED,
    UNVERIFIED,
    Clock,
    Dagster,
    RunnerCase,
    case_of,
    flags_of,
)
from tests.fast.runner_import import ABSENT, present
from tests.fast.test_runner_dagster_stop import trickle


class StopInThePoll(Dagster):
    """SIGTERM arrives while the runner polls for the run of the started schedule."""

    sent = False

    def answer(self, query: str) -> dict[str, Any]:
        if self.starts and "scheduleOrError" in query and not self.sent:
            self.sent = True
            signal.raise_signal(signal.SIGTERM)
        return super().answer(query)


class MidCaseStopWithoutReply(Dagster):
    """The case's own stop of the schedule takes effect, and its reply never comes. ``interrupt`` sends SIGTERM in the window that follows."""

    interrupt = False
    lost = False

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if "stopRunningSchedule" in body and self.starts == 1 and not self.lost:
            self.lost = True
            super().http(port, path, body, timeout)
            return 503, ""
        if self.interrupt and self.lost and "runsOrError" in body:
            self.interrupt = False
            signal.raise_signal(signal.SIGTERM)
        return super().http(port, path, body, timeout)


class MidCaseStopWithoutReplyThenSignal(MidCaseStopWithoutReply):
    interrupt = True


class UnconfirmedLocationStop(Dagster):
    """The stop of the code location gets no reply, and takes effect 5 seconds later. ``interrupt`` sends SIGTERM as it is sent."""

    interrupt = False
    lands_at: float | None = None

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock, old_schedule_runs=1)
        self.verbs: list[str] = []

    def service(self, verb: str, name: str) -> tuple[int, str]:
        if name == "dagster_code_location":
            self.verbs.append(verb)
            if verb == "stop":
                self.lands_at = self.clock.now + 5
                if self.interrupt:
                    signal.raise_signal(signal.SIGTERM)
                return 255, "TimeoutExpired"
        return super().service(verb, name)

    def tick(self) -> None:
        if self.lands_at is not None and self.clock.now >= self.lands_at:
            self.lands_at = None
            self.stopped_services.add("dagster_code_location")
        super().tick()


class UnconfirmedLocationStopAndSignal(UnconfirmedLocationStop):
    interrupt = True


class WebServerStack(Dagster):
    """What the web server case asks for. SIGTERM arrives with the answer on the health path, and every later request is noted."""

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock)
        self.after_stop: list[str] = []
        self.stopped = False

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if self.stopped:
            self.after_stop.append(" ".join(args[:3]))
        if args[:2] == ["docker", "inspect"]:
            if "NetworkSettings" in args[3]:
                return 0, '[{"HostIp": "127.0.0.1"}]' if "3000/tcp" in args[3] else "{}"
            return 0, "healthy\n"
        return super().run(args, **options)

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if path != "/graphql":
            self.stopped = True
            signal.raise_signal(signal.SIGTERM)
            return 200, '{"dagster_webserver_version": "1"}'
        return super().http(port, path, body, timeout)

    def addresses(self, admit: Any = None) -> list[str]:
        self.after_stop.append("addresses")
        return ["10.0.0.1"]

    def probe(self, address: str, port: int, path: str) -> str:
        self.after_stop.append("probe")
        return "no answer"


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class StopRule(RunnerCase):
    def stopped_run(self, dagster: Dagster, cases: str) -> list[dict[str, Any]]:
        """One host run that SIGTERM stops, and its one record. Each test holds its own reason first, then the outcome with ``assert_unverified``."""
        result, saved = self.main_run(dagster, "host", cases)
        self.assertEqual(1, result)
        self.assertEqual(1, len(saved))
        return saved

    def assert_unverified(self, saved: list[dict[str, Any]]) -> None:
        self.assertEqual(UNVERIFIED, saved[0]["outcome"])
        self.assertFalse(case_of(saved, STATE_UNVERIFIED)["passed"])

    def test_a_stopped_run_records_the_state_as_unverified_also_when_every_change_was_confirmed(self) -> None:
        saved = self.stopped_run(StopInThePoll(self.clock), "schedule")
        self.assert_unverified(saved)
        self.assertEqual([], [name for name, value in flags_of(saved, STATE_UNVERIFIED).items() if value])
        self.assertTrue(case_of(saved, "schedule left stopped")["passed"])

    def test_a_stop_in_the_web_server_case_sends_no_further_request(self) -> None:
        dagster = WebServerStack(self.clock)
        saved = self.stopped_run(dagster, "web_server")
        self.assertTrue(dagster.stopped)
        self.assertEqual([], dagster.after_stop)
        self.assert_unverified(saved)

    def test_a_stop_whose_reply_never_came_is_named_unconfirmed(self) -> None:
        saved = self.stopped_run(MidCaseStopWithoutReplyThenSignal(self.clock), "schedule")
        self.assertTrue(flags_of(saved, STATE_UNVERIFIED)["a stop of the schedule is pending or unconfirmed"])
        self.assert_unverified(saved)

    def test_no_start_follows_a_stop_of_the_schedule_that_was_never_confirmed(self) -> None:
        stack, dagster = self.stack(MidCaseStopWithoutReply)
        self.runner.schedule(stack)
        self.assertEqual(1, dagster.starts)
        self.assertFalse(self.passed(stack, "schedule started again"))

    def test_a_cleanup_after_a_stop_sends_one_stop_of_the_schedule_and_one_removal_of_the_marker(self) -> None:
        dagster = StopInThePoll(self.clock, stops_that_work=0)
        saved = self.stopped_run(dagster, "schedule")
        self.assertEqual(1, dagster.stop_requests)
        self.assertFalse(case_of(saved, "schedule left stopped")["passed"])
        self.assert_unverified(saved)
        removals: list[str] = []

        class StopAfterTheWrite(Dagster):
            def make_file(self, name: str, content: str) -> tuple[int, str]:
                reply = super().make_file(name, content)
                signal.raise_signal(signal.SIGTERM)
                return reply

            def remove_files(self, names: list[str]) -> tuple[int, str]:
                removals.append(" ".join(names))
                return super().remove_files(names)

        saved = self.stopped_run(StopAfterTheWrite(self.clock, removal_works=False), "sensor")
        self.assertEqual(1, len(removals), removals)
        self.assertFalse(case_of(saved, "sensor marker removed")["passed"])
        self.assert_unverified(saved)

    def test_the_code_location_is_not_started_on_a_guess_after_an_unconfirmed_stop(self) -> None:
        for world in (UnconfirmedLocationStopAndSignal, UnconfirmedLocationStop):
            with self.subTest(world=world.__name__):
                stack, dagster = self.stack(world)
                with run_save.stop_rule(), contextlib.suppress(KeyboardInterrupt):
                    self.runner.restarts(stack)
                self.clock.sleep(30)
                self.assertEqual("stop", dagster.verbs[-1])
                self.assertNotIn("start", dagster.verbs)
                self.assertFalse(self.passed(stack, "code location started again"))
                self.assertFalse(self.passed(stack, "a change that the run sent is unresolved"))


class OneListingFailsAfterTheRemoval(Dagster):
    """The removal does nothing, and the first listing after it fails."""

    fail_next = False

    def remove_files(self, names: list[str]) -> tuple[int, str]:
        self.fail_next = True
        return super().remove_files(names)

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if self.fail_next and args[-1].endswith(f"ls {INBOX}"):
            self.fail_next = False
            return 255, ""
        return super().run(args, **options)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class RemovalEvidence(RunnerCase):
    def test_a_removal_counts_only_on_a_successful_listing_that_shows_the_marker_gone(self) -> None:
        stack, dagster = self.stack(OneListingFailsAfterTheRemoval, removal_works=False)
        self.runner.sensor(stack)
        self.assertEqual(1, len(dagster.inbox))
        self.assertFalse(self.passed(stack, "sensor marker removed"))
        self.assertFalse(self.flags(stack, "sensor on the same marker file")["the marker was removed to close the window"])


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class Ownership(RunnerCase):
    def test_nothing_of_a_files_content_reaches_the_log_or_the_record(self) -> None:
        marker, sentinel = "probe_0badd00d.marker", "synthetic-" + secrets.token_hex(12)
        dagster = Dagster(self.clock, inbox=(marker,))
        dagster.contents[marker] = sentinel + "\n"
        console = io.StringIO()
        result, saved = self.main_run(dagster, "host", "sensor", printed=console)
        self.assertEqual(1, result)
        self.assertFalse(flags_of(saved, "sensor marker left by an earlier run")["it holds no file with a marker's name"])
        self.assertNotIn(sentinel, json.dumps(saved) + console.getvalue())
        self.assertIn(marker, dagster.inbox)

    def test_the_check_in_the_container_prints_only_match_mismatch_or_unreadable(self) -> None:
        check = getattr(self.runner, "OWNER_CHECK", None)
        self.assertIsNotNone(check, "the runner has no check that compares the token inside the container")
        token = f"{OWNER} probe_0badd00d.marker"
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            (base / "own").write_text(f"{token}\n")
            for name, text in (("longer", f"{token}\nmore\n"), ("other", "an operator wrote this\n"), ("short", token)):
                (base / name).write_text(text)
            (base / "link").symlink_to(base / "own")
            (base / "folder").mkdir()
            os.mkfifo(base / "pipe")
            (base / "closed").write_text(f"{token}\n")
            (base / "closed").chmod(0)
            expected = {"own": "match", "longer": "mismatch", "other": "mismatch", "short": "mismatch", "link": "mismatch", "folder": "mismatch"}
            expected |= {"pipe": "mismatch", "missing": "unreadable"} | ({} if os.geteuid() == 0 else {"closed": "unreadable"})
            for name, word in expected.items():
                with self.subTest(name=name):
                    done = run_command(sys.executable, ["-I", "-c", str(check), str(base / name), token], timeout=30)
                    self.assertEqual((0, f"{word}\n", ""), (done.returncode, done.stdout, done.stderr))


class SensorAfter125Seconds(Dagster):
    """The marker's write takes 130 seconds to answer, and the sensor launches nothing until the marker is 125 seconds old."""

    made_at: float | None = None
    launched_after: float | None = None

    def make_file(self, name: str, content: str) -> tuple[int, str]:
        reply = super().make_file(name, content)
        self.made_at = self.clock.now
        self.clock.sleep(130)
        return reply

    def evaluate_sensor(self) -> None:
        if self.made_at is not None and self.clock.now - self.made_at < 125:
            self.add_tick(self.sensor_ticks, "SKIPPED", self.clock.now)
            return
        super().evaluate_sensor()
        if self.made_at is not None and self.launched_after is None and any(run["tags"].get(SENSOR_TAG) == SENSOR for run in self.history):
            self.launched_after = self.clock.now - self.made_at


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class Deadlines(RunnerCase):
    def test_the_sensors_deadline_runs_from_before_the_marker_is_written(self) -> None:
        stack, dagster = self.stack(SensorAfter125Seconds)
        self.runner.sensor(stack)
        self.assertIsNotNone(dagster.launched_after)
        self.assertGreater(dagster.launched_after or 0, 120)
        self.assertFalse(self.passed(stack, "sensor on its condition"))
        self.assert_left_clean(dagster)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class AJournalLineThatCannotBeWritten(RunnerCase):
    def run_with_a_failing_line(self, step: str, cases: str) -> tuple[int | str, dict[str, Any], Dagster, list[str], list[str]]:
        """The host run of ``cases`` whose first journal line of ``step`` cannot be written: its result and record, the stack, the later journal lines
        that were asked for and each registry read-back."""
        original = run_registry.Journal.append
        failed: list[str] = []
        later: list[str] = []
        read_backs: list[str] = []

        def append(journal: Any, name: str, ok: bool, *, check: bool = False) -> None:
            if failed:
                later.append(name)
            elif name == step:
                failed.append(name)
                raise OSError("planted: no space left on the device")
            original(journal, name, ok, check=check)

        def read_back(cleaner: Any, keep: Any = ()) -> bool:
            read_backs.append("read back")
            return True

        dagster = Dagster(self.clock)
        with mock.patch.object(run_registry.Journal, "append", append), mock.patch.object(run_registry.Cleaner, "read_back", read_back):
            result, [saved] = self.main_run(dagster, "host", cases)
        self.assertEqual([step], failed, "the planted journal failure was not reached")
        return result, saved, dagster, later, read_backs

    def test_a_schedule_restore_that_cannot_be_journaled_fails_the_run_and_ends_its_teardown(self) -> None:
        result, saved, dagster, later, read_backs = self.run_with_a_failing_line(self.runner.SCHEDULE_CLEANUP, "schedule,sensor")
        self.assertEqual((1, "fail", run_minimal.LEFT), (result, saved["outcome"], saved["cleanup"]))
        failing = [item["case"] for item in saved["observations"] if not item["passed"]]
        self.assertIn(run_minimal.JOURNAL_STEP, failing)
        self.assertEqual(([], []), (later, read_backs), "a later teardown step ran")
        self.assertEqual({}, dagster.contents, "a later case made a change that no journal would name")
        self.assertEqual([], [item["case"] for item in saved["observations"] if item["case"].startswith("sensor")], "a later case ran")
        self.assertIn(self.runner.CASES_AFTER_THE_JOURNAL, failing)

    def test_a_marker_restore_that_cannot_be_journaled_fails_the_run_and_ends_its_teardown(self) -> None:
        result, saved, dagster, later, read_backs = self.run_with_a_failing_line(self.runner.MARKER_CLEANUP, "sensor")
        self.assertEqual((1, "fail"), (result, saved["outcome"]))
        self.assertIn(run_minimal.JOURNAL_STEP, [item["case"] for item in saved["observations"] if not item["passed"]])
        self.assertEqual(([], []), (later, read_backs))


# Runs in the helper's own process, before the helper's text: what the helper gives its alarm and its connection, and when, written as the process ends.
NOTE_WAITS = """
import atexit, http.client, json, signal, time
notes = {}
real_alarm, real_connect = signal.setitimer, http.client.HTTPConnection.connect


def alarm(which, seconds, *rest):
    if seconds:
        notes.setdefault("alarm", [time.monotonic(), seconds])
    return real_alarm(which, seconds, *rest)


def connect(connection):
    notes["connect"] = [time.monotonic(), connection.timeout]
    real_connect(connection)


def write():
    notes["end"] = time.monotonic()
    with open(NOTES, "w") as out:
        json.dump(notes, out)


signal.setitimer, http.client.HTTPConnection.connect = alarm, connect
atexit.register(write)
"""


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class HostHelper(unittest.TestCase):
    """The helper that the host runs, as it is sent there, against a loopback server and the real clock."""

    def setUp(self) -> None:
        self.runner: Any = RunnerCase.runner_module()

    def call(self, port: int, deadline: str) -> tuple[Any, dict[str, Any]]:
        """One run of the helper's text in a process of its own: its result and the waits that it noted."""
        with tempfile.TemporaryDirectory(prefix="host_helper_") as folder:
            notes = Path(folder) / "waits.json"
            script = f"NOTES = {str(notes)!r}\n{NOTE_WAITS}{self.runner.REMOTE_HTTP}"
            done = run_command(sys.executable, ["-I", "-c", script, str(port), "/graphql", deadline], input_text="{}", timeout=120)
            return done, json.loads(notes.read_text())

    def test_a_reply_sent_slowly_cannot_outlast_the_deadline_of_the_hosts_helper(self) -> None:
        # Sent to its end, this reply takes 66 seconds.
        port, thread = trickle("length", b'{"data": 1}' * 12, 132, 0.5)
        done, waits = self.call(port, "2.000")
        thread.finished()
        # 3 is the helper's own end at its alarm. A reply that broke off ends it with another code.
        self.assertEqual(3, done.returncode, done.stderr[-2000:])
        self.assertEqual("", done.stdout)
        (armed, alarm), (connected, limit) = waits["alarm"], waits["connect"]
        self.assertEqual((2.0, 2.0), (alarm, limit))
        self.assertLessEqual(armed, connected, "the alarm covers the connect")
        # Measured in the helper's process from its alarm, so its start is no part of it: a deadline of twice the time ends later than this.
        self.assertLess(waits["end"] - armed, 3.5)
        # The same exchange inside its deadline still arrives whole.
        port, thread = trickle("length", b'{"data": 1}', 3, 0.01)
        done, waits = self.call(port, "30.000")
        thread.finished()
        self.assertEqual((0, '200\n{"data": 1}', 30.0), (done.returncode, done.stdout, waits["alarm"][1]))


if __name__ == "__main__":
    unittest.main()
