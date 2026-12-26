"""The health check of the streaming service: it passes only while the job's query is active.

Isolation is needed because the real check needs Spark, Kafka and Docker. Failure modes covered here, each failing first:

- the check passes before a query runs, when no checkpoint is named, or when its mark is missing, old or cannot be read;
- a mark that an earlier run of the same container left makes a new run look healthy before its query runs;
- the job writes no mark while its query is active, writes one after the query ended or leaves it while it shuts an ended query down
  (``test_stream_service_process.py`` holds the order against the real ``main``, and which launch may write or remove the mark);
- a mark that cannot be written is swallowed, so a running query looks unhealthy with no reason.

The real service on a host is proved by the live batch.
"""

from __future__ import annotations

import io
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.ingestion.closed import ClosedInputError
from spark.jobs import stream_features
from spark.streaming import health
from spark.streaming.checkpoint import CheckpointFormatError
from spark.streaming.query import run_query, wait_for_query
from tests.fast.test_stream_query import FakeQuery

NOW = 1_800_000_000.0


class Marked(unittest.TestCase):
    def setUp(self) -> None:
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        self.folder = Path(made.name).resolve()
        self.checkpoint = self.folder / "ck"
        self.checkpoint.mkdir()
        self.mark = self.checkpoint / health.HEALTH_NAME
        patched = mock.patch.dict(os.environ, {"STREAM_CHECKPOINT_DIR": str(self.checkpoint)})
        patched.start()
        self.addCleanup(patched.stop)

    def aged(self, seconds: float) -> None:
        self.mark.touch()
        os.utime(self.mark, (NOW - seconds, NOW - seconds))


class CheckTest(Marked):
    def code(self) -> int:
        with mock.patch("time.time", return_value=NOW):
            return health.main()

    def test_the_check_fails_with_no_mark_and_passes_with_a_fresh_one(self) -> None:
        self.assertEqual(1, self.code())
        self.aged(0)
        self.assertEqual(0, self.code())

    def test_a_mark_is_fresh_up_to_its_age_limit_and_stale_after_it(self) -> None:
        self.assertEqual(60.0, health.MAX_AGE_SECONDS)
        self.aged(60)
        self.assertEqual(0, self.code())
        self.aged(61)
        self.assertEqual(1, self.code())

    def test_a_mark_that_cannot_be_read_fails_the_check(self) -> None:
        (self.folder / "file").touch()
        with mock.patch.dict(os.environ, {"STREAM_CHECKPOINT_DIR": str(self.folder / "file")}):
            self.assertEqual(1, self.code())

    def test_the_check_fails_when_no_checkpoint_is_named_also_with_a_mark_in_the_working_folder(self) -> None:
        here = Path.cwd()
        os.chdir(self.checkpoint)
        self.addCleanup(os.chdir, here)
        self.aged(0)
        for environment in ({}, {"STREAM_CHECKPOINT_DIR": ""}):
            with self.subTest(environment=environment), mock.patch.dict(os.environ, environment, clear=True):
                self.assertEqual(1, self.code())

    def test_a_mark_that_cannot_be_written_is_a_refusal_with_no_path(self) -> None:
        self.mark.mkdir()
        with self.assertRaises(ClosedInputError) as caught:
            health.beat(self.checkpoint)
        self.assertNotIn(str(self.folder), str(caught.exception))

    def test_a_beat_writes_a_fresh_mark_and_a_clear_removes_it_also_when_there_is_none(self) -> None:
        health.clear(self.checkpoint)
        health.beat(self.checkpoint)
        self.assertEqual(0, health.main())
        health.clear(self.checkpoint)
        health.clear(self.checkpoint)
        self.assertEqual(1, health.main())


class WaitTest(unittest.TestCase):
    def test_the_wait_calls_the_beat_after_each_slice_in_which_the_query_stays_active_and_never_after_it_ended(self) -> None:
        seen: list[int] = []
        query = FakeQuery(3)
        wait_for_query(query, None, lambda: False, 5.0, lambda: seen.append(query.waits))
        self.assertEqual([1, 2], seen)

    def test_a_query_that_ends_in_its_first_slice_gets_no_beat(self) -> None:
        seen: list[int] = []
        wait_for_query(FakeQuery(1, RuntimeError("the topic is missing")), None, lambda: False, 5.0, lambda: seen.append(1))
        self.assertEqual([], seen)

    def test_a_beat_that_cannot_be_written_is_the_failure_of_the_wait(self) -> None:
        failure = PermissionError("denied")
        self.assertIs(failure, wait_for_query(FakeQuery(10**6), None, lambda: False, 5.0, mock.Mock(side_effect=failure)))

    def test_the_run_passes_its_beat_to_the_wait(self) -> None:
        beat = mock.Mock()
        run_query(FakeQuery(3), mock.Mock(), None, lambda: False, 5.0, beat)
        self.assertEqual(2, beat.call_count)


class JobTest(Marked):
    def environment(self) -> dict[str, str]:
        return {"KAFKA_BOOTSTRAP": "k:9092", "REGISTRY_URL": "http://r/v3", "STREAM_CHECKPOINT_DIR": str(self.checkpoint)}

    def test_the_job_gives_its_wait_the_beat_that_writes_the_mark_and_the_end_that_removes_it(self) -> None:
        given: list[Any] = []

        def run(*arguments: Any) -> None:
            given.extend(arguments[5:])

        with (
            mock.patch.dict(os.environ, self.environment()),
            mock.patch.object(stream_features, "NessieClient"),
            mock.patch.object(stream_features, "required_environment", return_value="http://nessie"),
            mock.patch.object(stream_features, "ensure_branch"),
            mock.patch.object(stream_features, "load_clinical"),
            mock.patch.object(stream_features, "build_session"),
            mock.patch.object(stream_features, "LakeSinks"),
            mock.patch.object(stream_features, "start_query"),
            mock.patch.object(stream_features, "run_query", side_effect=run),
            mock.patch.dict("sys.modules", {"replay.service.registry": mock.Mock(), "replay.service.wire_codec": mock.Mock()}),
            mock.patch("signal.signal"),
            mock.patch("sys.stdout", new_callable=io.StringIO),
        ):
            self.assertEqual(0, stream_features.main())
        self.assertEqual(2, len(given))
        self.assertFalse(self.mark.exists())
        given[0]()
        self.assertTrue(self.mark.exists())
        given[1]()
        self.assertFalse(self.mark.exists())


class StartupMarkTest(unittest.TestCase):
    """The lock holder touches the health mark only in a folder that the checkpoint check accepted, and only a regular mark file counts or is removed."""

    def test_a_mark_in_a_folder_that_is_no_checkpoint_is_left_and_the_job_refuses(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / health.HEALTH_NAME).write_text("someone else's\n")
            with self.assertRaises(CheckpointFormatError):
                stream_features.prepare_checkpoint(folder)
            self.assertEqual("someone else's\n", (folder / health.HEALTH_NAME).read_text())

    def test_an_old_mark_in_an_accepted_checkpoint_is_removed(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch) / "checkpoint"
            stream_features.prepare_checkpoint(folder)
            health.beat(folder)
            stream_features.prepare_checkpoint(folder)
            self.assertFalse((folder / health.HEALTH_NAME).exists())

    def test_a_folder_at_the_mark_path_refuses_the_start_and_fails_the_health_check(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch) / "checkpoint"
            stream_features.prepare_checkpoint(folder)
            (folder / health.HEALTH_NAME).mkdir()
            with self.assertRaises(CheckpointFormatError):
                stream_features.prepare_checkpoint(folder)
            with mock.patch.dict(os.environ, {health.CHECKPOINT_VARIABLE: str(folder)}):
                self.assertEqual(1, health.main())
            self.assertTrue((folder / health.HEALTH_NAME).is_dir())


if __name__ == "__main__":
    unittest.main()
