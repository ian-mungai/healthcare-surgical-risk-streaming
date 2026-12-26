"""The streaming control proves the job's deduplication: the readings that the job drops as source duplicates are exactly the ones the manifest repeats.

Comparing feature rows and counts cannot prove it. A repeated reading with the same value gives the same rows whichever copy is kept, and the ledger counts the
same total when no copy is dropped. So the control compares the IDs of the job's ``source_duplicate`` decisions with the IDs that the manifest alone calls
repeated: of the readings of one registry track at one case time in one occurrence, every one but the first in the file.

The runner's own ``control`` runs, with stand-ins for the stack. The records come from the job's own core on a synthetic replay, and the manifest from the
replay's own code.

Failure modes covered here:

- A job that drops no repeated reading passes the control, because the repeated values are equal and the counts add up.
- A job that drops the first reading and keeps a later one, or drops a reading that the manifest does not repeat, passes.
- A job that keeps the last of two readings with different values gives the rows of the first (the control of this test's own recording).
- After a stop at the first sink commit or a broker restart, the finished lake lacks a source_duplicate decision (a write that the resumed job skipped) and
  the case passes, because its rows and messages are the same.

The two restart cases of the runner run the same way: the job stopped at its first sink commit, and restarted from its saved state between the two repeats.
Their lake, messages and batch values are made from the job's own records and the batch probe (``tests/e2e/stream_stack/batch_oracle.py``).

The runner is untracked, so the tests run only where it is on disk. Nothing starts.
"""

from __future__ import annotations

import hashlib
import json
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, replace
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.manifest import Manifest, build_manifest
from replay.events.recording import CaseRecording
from replay.events.schedule import Plan, first_due_instant, freeze
from replay.events.stream import earliest_due_offset_us
from spark.streaming import occurrence
from spark.streaming.model import DecisionRecord, FeatureRecord, LedgerRecord, Record
from tests.fast import run_minimal
from tests.fast.runner_import import import_runner, present, safe_execute
from tests.fast.stream_support import CONTEXT, HEART_RATE, RUN, SECOND, events_for, features_of, oracle_values, run_stream, synthetic_recording, values_of

ORACLE = Path(__file__).resolve().parents[1] / "e2e" / "stream_stack" / "batch_oracle.py"
DROP_STEP = "the job drops exactly the readings that the manifest repeats"

REPEATED_US = 41 * SECOND
# The window admits one occurrence of the case: its operation starts at 30 s, and the next occurrence's would start at 430 s.
WINDOW_US = 200 * SECOND


RUN_HEX = "0a1b2c3d"


def minimal_record(runner: ModuleType) -> run_minimal.MinimalRecord:
    """The record of the minimal form whose fixed texts are the streaming runner's and the replay runner's."""
    return run_minimal.MinimalRecord(feature="stand-in", slug="stream_features", rerun="none", sources=(Path(str(runner.__file__)), runner.REPLAY_SOURCE))


def with_equal_repeat(recording: CaseRecording) -> CaseRecording:
    """The recording with both heart rate readings at 41 s given the first one's value, so that no row can tell which of them the job kept."""
    tracks = []
    for track in recording.numeric:
        if track.name == HEART_RATE:
            first = next(value for time, value in track.readings if time == REPEATED_US)
            track = replace(track, readings=tuple((time, first if time == REPEATED_US else value) for time, value in track.readings))
        tracks.append(track)
    return replace(recording, numeric=tuple(tracks))


def manifest_of(recording: CaseRecording) -> Manifest:
    plan = Plan(RUN, 1, (recording.times,), 0, 0, WINDOW_US)
    frozen = freeze(plan, first_due_instant(plan, lambda case: earliest_due_offset_us(recording)))
    return build_manifest(frozen, {recording.times.case_id: recording})


@contextmanager
def no_deduplication() -> Iterator[None]:
    """The job with its source deduplication off: a later reading of a time replaces the held one, and no decision is made."""
    real = occurrence.apply

    def keep_last(state: Any, event: Any, lateness_us: int, context: Any, records: list[Record]) -> bool:
        if event.kind == "numeric":
            state.numeric.get(event.track, {}).pop(event.case_time_us, None)
        return real(state, event, lateness_us, context, records)

    with mock.patch.object(occurrence, "apply", keep_last):
        yield


def lake_of(records: list[Record]) -> dict[str, Any]:
    return {
        "decisions": {"rows": [asdict(record) for record in records if isinstance(record, DecisionRecord)]},
        "ledgers": {"rows": [asdict(record) for record in records if isinstance(record, LedgerRecord)]},
    }


@unittest.skipUnless(present("stream_features"), "the temporary streaming runners are not in this checkout")
class ControlDeduplication(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: ModuleType = import_runner("stream_features")
        self.recording = with_equal_repeat(synthetic_recording())
        self.manifest = manifest_of(self.recording)
        self.events = events_for(self.recording, start_us=0)

    def job(self) -> dict[str, Any]:
        records, _ = run_stream(self.events)
        return lake_of(records)

    def control_failures(self, lake: dict[str, Any]) -> list[str]:
        """The steps that the runner's own control fails for this lake, with every other part of the stack standing in."""
        record = minimal_record(self.runner)
        stack = SimpleNamespace(
            new_input_topic=lambda label: None,
            new_output_topic=lambda label: "feature_ready_stand_in",
            ready_messages=lambda topic: [],
            token=RUN_HEX,
        )
        stand_ins: dict[str, Any] = {
            "control_run": lambda *arguments: (None, self.manifest, "", None),
            "batch_for": lambda stack, expected: ({key: None for key in range(len(expected))}, {name: 1 for name in self.runner.COVERAGE_NAMES}),
            "complete": lambda *arguments, **settings: (lake, 1),
            "lake_problems": lambda *arguments: [],
            "reconcile": lambda *arguments, **settings: 0,
            "tag_run": lambda *arguments, **settings: None,
        }
        with mock.patch.multiple(self.runner, **stand_ins):
            self.runner.control(stack, record, None, {"feature_ready": 1}, None)
        return [observation.step for observation in record.observations if not observation.passed]

    def dropped(self, lake: dict[str, Any]) -> list[str]:
        return [row["event_id"] for row in lake["decisions"]["rows"] if row["decision"] == "source_duplicate"]

    def test_control_the_jobs_own_deduplication_passes_the_control(self) -> None:
        self.assertEqual(sorted(self.manifest.events), sorted(event.event_id for event in self.events), "the job replays exactly the manifest's events")
        lake = self.job()
        self.assertEqual(1, len(self.dropped(lake)))
        self.assertEqual([], self.control_failures(lake))

    def test_a_job_that_drops_no_repeated_reading_fails_the_control(self) -> None:
        with no_deduplication():
            lake = self.job()
        self.assertEqual([], self.dropped(lake))
        self.assertTrue(self.control_failures(lake), "the control passed a job that deduplicates nothing")

    def test_a_job_that_drops_the_first_reading_in_place_of_the_repeat_fails_the_control(self) -> None:
        lake = self.job()
        for row in lake["decisions"]["rows"]:
            if row["decision"] == "source_duplicate":
                self.assertTrue(row["event_id"].endswith("|1"))
                row["event_id"] = row["event_id"][:-1] + "0"
        self.assertTrue(self.control_failures(lake), "the control passed a job that dropped the first reading of the time")

    def test_a_job_that_also_drops_a_reading_that_is_not_repeated_fails_the_control(self) -> None:
        lake = self.job()
        single = next(event for event in self.manifest.events if f"|{HEART_RATE}|{43 * SECOND}|" in event)
        extra = {**next(row for row in lake["decisions"]["rows"] if row["decision"] == "source_duplicate"), "event_id": single}
        lake["decisions"]["rows"].append(extra)
        self.assertTrue(self.control_failures(lake), "the control passed a job that dropped a reading with no repeat")


@unittest.skipUnless(present("stream_features") and ORACLE.is_file(), "the temporary streaming runners are not in this checkout")
class RestartCasesDeduplication(unittest.TestCase):
    """Two heart rate readings repeat, at 41 s and 43 s, each with its first value. The job stops or restarts between the two repeats."""

    def setUp(self) -> None:
        self.runner: ModuleType = import_runner("stream_features")
        recording = with_equal_repeat(synthetic_recording(extra_hr=((43 * SECOND, 61.0),)))
        self.manifest = manifest_of(recording)
        events = events_for(recording, start_us=0)
        context = replace(CONTEXT, version=self.runner.feature_version())
        second = next(
            index for index, event in enumerate(events) if event.track == HEART_RATE and event.case_time_us == 43 * SECOND and event.discriminator == 1
        )
        before, _ = run_stream(events[:second], context)
        records, _ = run_stream(events, context, batch_size=second, restart=True)
        self.expected = self.runner.expected_features(self.manifest, context.version)
        probe = safe_execute(ORACLE, "batch_oracle_for_the_restart_cases").CaseBatch(recording)
        rows, self.messages, self.batch = [], [], {}
        for item in records:
            if isinstance(item, FeatureRecord):
                row = asdict(item)
                features = json.loads(item.row_json)["features"]
                row["features_sha256"] = hashlib.sha256(json.dumps(features, sort_keys=True).encode()).hexdigest()
                rows.append(row)
                self.messages.append({"payload": row, "record": "FeatureReady", "partition": item.room, "content_id": 1})
                value = probe.row(item.cutoff_case_time_us)
                self.batch[(item.occurrence_id, item.cutoff_case_time_us)] = self.runner.BatchRow(value["sha256"], value["eligible"], tuple(value["reasons"]))
        done = lake_of(records)
        self.finished: dict[str, Any] = {
            "features": {"rows": rows, "snapshots": [1]},
            "decisions": {**done["decisions"], "snapshots": [1, 2]},
            "ledgers": {**done["ledgers"], "snapshots": [1]},
            "errors": {"rows": [], "snapshots": []},
        }
        # The first table that the job commits is the decisions table, which holds the first repeat's decision.
        self.first_write: dict[str, Any] = {name: {"rows": [], "snapshots": []} for name in self.finished}
        self.first_write["decisions"] = {"rows": lake_of(before)["decisions"]["rows"], "snapshots": [1]}
        self.missing = {**self.finished, "decisions": self.first_write["decisions"]}
        self.assertEqual((2, 1), (len(self.finished["decisions"]["rows"]), len(self.missing["decisions"]["rows"])))

    def stop_case(self, finished: dict[str, Any]) -> list[str]:
        """The failed steps of the runner's stop-at-the-first-sink-commit case, with the stack standing in."""
        record = minimal_record(self.runner)
        stack = SimpleNamespace(
            new_output_topic=lambda label: "feature_ready_stand_in",
            stream=mock.Mock(side_effect=[SimpleNamespace(returncode=75, stdout="", stderr=""), SimpleNamespace(returncode=0, stdout="", stderr="")]),
            lake=mock.Mock(side_effect=[self.first_write, finished]),
            ready_messages=lambda topic: self.messages,
            token=RUN_HEX,
        )
        self.runner.stop_after_first_commit(stack, record, {"feature_ready": 1}, self.manifest, self.expected, self.batch)
        return [observation.step for observation in record.observations if not observation.passed]

    def broker_case(self, finished: dict[str, Any]) -> list[str]:
        """The failed steps of the runner's broker restart case, with the stack and the broker's progress standing in."""
        record = minimal_record(self.runner)
        answer = SimpleNamespace(returncode=0, stdout="0\n", stderr="")
        stack = SimpleNamespace(
            new_output_topic=lambda label: "feature_ready_stand_in",
            declare_reference=lambda name: None,
            env={},
            start_detached=lambda *arguments: "stand_in_container",
            remove_container=lambda name: True,
            ok=lambda result, what: result,
            docker=lambda *arguments, **options: answer,
            stream=mock.Mock(return_value=answer),
            lake=mock.Mock(return_value=finished),
            ready_messages=lambda topic: self.messages,
            token=RUN_HEX,
        )
        progress: dict[str, Any] = {
            "wait_for_committed_progress": lambda *arguments: ({0: 5}, {0: 10}, 0.0),
            "restart_broker_while_unread": lambda *arguments: ({0: 5}, {0: 10}),
            "await_recovery": lambda *arguments: {0: 10},
        }
        with mock.patch.multiple(self.runner, **progress):
            self.runner.broker_restart(stack, record, {"feature_ready": 1}, self.manifest, self.expected, self.batch)
        return [observation.step for observation in record.observations if not observation.passed]

    def test_control_the_finished_lake_of_the_resumed_job_passes_both_restart_cases(self) -> None:
        self.assertEqual(([], []), (self.stop_case(self.finished), self.broker_case(self.finished)))

    def test_a_decision_missing_after_the_stop_at_the_first_commit_fails_the_stop_case(self) -> None:
        self.assertEqual([DROP_STEP], self.stop_case(self.missing))

    def test_a_decision_missing_after_the_broker_restart_fails_the_broker_case(self) -> None:
        self.assertEqual([DROP_STEP], self.broker_case(self.missing))


class DistinctRepeat(unittest.TestCase):
    """The two readings at 41 s differ (66 and 90 beats a minute), so the rows tell which the job kept."""

    def test_control_the_job_keeps_the_first_of_two_different_readings_and_a_job_that_keeps_the_last_gives_other_rows(self) -> None:
        recording = synthetic_recording()
        events = events_for(recording)
        cutoff = 60 * SECOND
        first = features_of(run_stream(events)[0])[cutoff]
        with no_deduplication():
            last = features_of(run_stream(events)[0])[cutoff]
        self.assertEqual(oracle_values(recording, cutoff), values_of(first))
        self.assertNotEqual(values_of(first), values_of(last))


if __name__ == "__main__":
    unittest.main()
