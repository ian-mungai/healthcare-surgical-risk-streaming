"""The process of the always-on streaming job: one writer for a checkpoint, fixed output, and a health mark that ends with the wait.

Isolation is needed because the real job needs Spark, Kafka and Docker. Each case runs the real ``main`` with the real settings, checkpoint check, lock, wait
and health mark; only Spark, Nessie and the registry are stand-ins. The second writer is also a real process, started through the service's own launcher.
Failure modes covered here, each failing first:

- a second copy of the job (``docker compose run`` beside the running service, or a second start in the same container) writes to the same topic, branch and
  checkpoint, or removes the health mark of the running copy before it is refused;
- a launch that does not hold the checkpoint's lock (a setting or a checkpoint that is refused, a lock that cannot be taken) or a job on another checkpoint
  writes or removes the running writer's health mark, or the next holder keeps the mark that a killed holder left;
- the lock outlives its writer, so a restart of the service cannot resume, or it leaves a file that the format check takes for checkpoint content;
- a lock that cannot be taken lets the job run, or another name of the same folder takes a lock of its own;
- the job writes a count, an offset or another value of the query's progress when it stops;
- the health mark stays fresh while a query that has stopped, failed or ended is shut down, or a mark that cannot be removed is ignored.
"""

from __future__ import annotations

import io
import os
import signal
import sys
import threading
import unittest
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import results
from scripts.process import run_command
from scripts.stack.nessie import NessieError
from spark import launcher
from spark.jobs import stream_features
from spark.streaming import health
from spark.streaming.checkpoint import EXIT_CODE as CHECKPOINT_EXIT_CODE
from spark.streaming.checkpoint import STATE_FORMAT_FILE, CheckpointFormatError, checkpoint_key
from tests.fast.test_stream_health import Marked

ROOT = Path(__file__).resolve().parents[2]
IN_USE_EXIT_CODE = 4
# The job's own line of the lock, when its main runs in the test's process.
IN_USE_LINE = "stream_features: checkpoint_in_use: another streaming job holds the lock of this checkpoint, so this one did nothing\n"
# Through the launcher, a job that exits with a status shows only the launcher's fixed advice and that status (lead rule E7): the job's line is held and
# dropped.
LAUNCHED_IN_USE_LINE = "spark_launcher: job_exited 4\n"
STOPPED_LINE = "stream_features: stopped\n"
PROGRESS_FIGURE = 424_242
WAIT_SECONDS = 30.0
LATER_JOB_SECONDS = 10.0


class ServiceQuery:
    """A query that stays active for ``slices`` waits. In its last wait it does ``ending``: ``stop`` sends the job the stop signal, ``fail`` stores a failure
    and ``end`` ends with no exception. Each stop records whether the health mark was still there."""

    def __init__(self, mark: Path, handlers: dict[int, Any], ending: str = "stop", slices: int = 2) -> None:
        self.mark, self.handlers, self.ending, self.slices = mark, handlers, ending, slices
        self.waits = 0
        self.beaten = False
        self.stop_handler: Any = None
        self.marked_at_stop: list[bool] = []
        self.on_wait: Any = None

    @property
    def isActive(self) -> bool:  # noqa: N802
        return self.ending == "stop" or self.waits < self.slices

    @property
    def lastProgress(self) -> dict[str, Any]:  # noqa: N802
        return {"numInputRows": PROGRESS_FIGURE, "stateOperators": [{"numRowsTotal": PROGRESS_FIGURE}], "sources": [{"endOffset": PROGRESS_FIGURE}]}

    def awaitTermination(self, timeout: float) -> bool:  # noqa: N802
        self.waits += 1
        self.beaten = self.beaten or self.mark.exists()
        # The handler of this query's own job: a later job in the same process installs its own over it.
        self.stop_handler = self.stop_handler or self.handlers.get(signal.SIGTERM)
        if self.on_wait is not None:
            self.on_wait(self.waits)
        if self.waits >= self.slices and self.ending == "stop":
            self.stop_handler(signal.SIGTERM, None)
        return not self.isActive

    def exception(self) -> BaseException | None:
        return RuntimeError(f"offset {PROGRESS_FIGURE}") if self.ending == "fail" and not self.isActive else None

    def stop(self) -> None:
        self.marked_at_stop.append(self.mark.exists())


class Job(Marked):
    def setUp(self) -> None:
        super().setUp()
        self.checkpoint.rmdir()
        self.handlers: dict[int, Any] = {}
        self.session = mock.Mock()
        self.session_marked: list[bool] = []
        self.session.stop.side_effect = lambda: self.session_marked.append(self.mark.exists())
        self.queries: list[ServiceQuery] = []
        self.made: list[ServiceQuery] = []

    def environment(self, **more: str) -> dict[str, str]:
        return {"KAFKA_BOOTSTRAP": "kafka:9092", "REGISTRY_URL": "http://registry/apis/registry/v3", "STREAM_CHECKPOINT_DIR": str(self.checkpoint), **more}

    def query(self, ending: str = "stop", slices: int = 2) -> ServiceQuery:
        made = ServiceQuery(self.mark, self.handlers, ending, slices)
        self.made.append(made)
        return made

    @contextmanager
    def stand_ins(self, **settings: str) -> Iterator[None]:
        def started(*arguments: Any) -> ServiceQuery:
            found = self.made.pop(0) if self.made else ServiceQuery(self.mark, self.handlers)
            self.queries.append(found)
            return found

        with (
            mock.patch.dict(os.environ, self.environment(**settings)),
            mock.patch.object(stream_features, "NessieClient"),
            mock.patch.object(stream_features, "required_environment", return_value="http://nessie"),
            mock.patch.object(stream_features, "ensure_branch"),
            mock.patch.object(stream_features, "load_clinical"),
            mock.patch.object(stream_features, "build_session", return_value=self.session),
            mock.patch.object(stream_features, "LakeSinks"),
            mock.patch.object(stream_features, "start_query", side_effect=started),
            mock.patch.dict("sys.modules", {"replay.service.registry": mock.Mock(), "replay.service.wire_codec": mock.Mock()}),
            mock.patch("signal.signal", side_effect=lambda number, handler: self.handlers.__setitem__(number, handler)),
        ):
            yield

    def run_job(self, **settings: str) -> tuple[int, str, str]:
        output, errors = io.StringIO(), io.StringIO()
        with self.stand_ins(**settings), redirect_stdout(output), redirect_stderr(errors):
            code = stream_features.main()
        return code, output.getvalue(), errors.getvalue()

    @contextmanager
    def writer(self) -> Iterator[list[int]]:
        """A first job that is held inside its query, with its mark written, until the block ends. Yields the list that gets its exit status then. Its
        stand-ins hold for the whole block, so a later job of the block runs with them too."""
        writing, release = threading.Event(), threading.Event()
        first = self.query(slices=2)

        def hold(waits: int) -> None:
            if waits == 2:
                writing.set()
                release.wait(WAIT_SECONDS)

        first.on_wait = hold
        codes: list[int] = []
        output = io.StringIO()
        with self.stand_ins(), redirect_stdout(output), redirect_stderr(output):
            job = threading.Thread(target=lambda: codes.append(stream_features.main()), daemon=True)
            job.start()
            try:
                self.assertTrue(writing.wait(WAIT_SECONDS), "the first job never reached its query")
                yield codes
            finally:
                release.set()
                job.join(WAIT_SECONDS)

    def later_job(self, **settings: str) -> tuple[int, str, str]:
        """A job started in this process while ``writer`` holds the first one. It must end by itself: a job that waits for the lock fails the case."""
        output, errors = io.StringIO(), io.StringIO()
        codes: list[int] = []
        with mock.patch.dict(os.environ, settings), redirect_stdout(output), redirect_stderr(errors):
            job = threading.Thread(target=lambda: codes.append(stream_features.main()), daemon=True)
            job.start()
            job.join(LATER_JOB_SECONDS)
        self.assertFalse(job.is_alive(), "the later job waits instead of ending")
        return codes[0], output.getvalue(), errors.getvalue()


class SingleWriterTest(Job):
    def second_process(self) -> tuple[int, str, str]:
        """A real second job on the same checkpoint, through the service's launcher. Its Nessie address answers nothing, so a job that passed the lock would
        end there with exit status 1."""
        environment = {key: value for key, value in os.environ.items() if not key.startswith("STREAM_")}
        environment |= self.environment(NESSIE_URI="http://127.0.0.1:9/api/v2", **{launcher.WORKLOAD_VARIABLE: "stream"})
        done = run_command(sys.executable, ["-m", "spark.launcher", "stream_features"], timeout=60, cwd=ROOT, env=environment)
        return done.returncode, done.stdout, done.stderr

    def test_a_second_copy_is_refused_while_the_first_writes_and_a_later_start_resumes(self) -> None:
        with self.writer() as codes:
            self.assertTrue(self.mark.exists())
            self.assertEqual((IN_USE_EXIT_CODE, "", IN_USE_LINE), self.later_job())
            self.assertEqual(1, len(self.queries), "the refused copy started a query")
            self.assertTrue(self.mark.exists(), "the refused copy removed the running writer's health mark")
            self.assertEqual(
                (
                    IN_USE_EXIT_CODE,
                    "",
                    "stream_features: checkpoint_in_use: another streaming job holds the lock of this checkpoint, so this one did nothing\n",
                ),
                self.second_process(),
            )
        self.assertEqual([0], codes)
        self.assertEqual(0, self.run_job()[0], "the lock outlived its writer")
        self.assertEqual(2, len(self.queries))

    def test_another_name_of_the_same_folder_meets_the_same_lock(self) -> None:
        self.checkpoint.mkdir()
        (self.folder / "alias").symlink_to(self.checkpoint)
        with self.writer():
            for spelling in (f"{self.folder}/alias", f"{self.checkpoint}/", f"{self.folder}/ck/../ck"):
                with self.subTest(spelling):
                    self.assertEqual((IN_USE_EXIT_CODE, "", IN_USE_LINE), self.later_job(STREAM_CHECKPOINT_DIR=spelling))
        self.assertEqual(1, len(self.queries))

    def test_another_checkpoint_has_a_lock_of_its_own(self) -> None:
        with self.writer():
            self.assertEqual(0, self.later_job(STREAM_CHECKPOINT_DIR=f"{self.folder}/other")[0])
        self.assertEqual(2, len(self.queries))

    def test_the_lock_of_a_job_whose_query_failed_is_free_again(self) -> None:
        self.query("fail")
        self.assertEqual(1, self.run_job()[0])
        self.assertEqual(0, self.run_job()[0])

    def test_the_lock_adds_no_file_to_the_checkpoint(self) -> None:
        self.assertEqual(0, self.run_job()[0])
        self.assertEqual([STATE_FORMAT_FILE], [path.name for path in self.checkpoint.iterdir()], "the lock or the health mark stayed after a stop")

    def test_a_lock_that_cannot_be_taken_refuses_the_job_before_its_query_with_the_checkpoint_refusal(self) -> None:
        with mock.patch("fcntl.flock", side_effect=OSError(f"{self.checkpoint} cannot be locked")):
            code, _, errors = self.run_job()
        self.assertEqual(CHECKPOINT_EXIT_CODE, code)
        self.assertEqual("stream_features: the checkpoint cannot be read\n", errors)
        self.assertEqual([], self.queries)

    def test_a_checkpoint_that_is_a_file_is_refused_and_left_as_it_is(self) -> None:
        self.checkpoint.write_text("kept\n")
        self.assertEqual(CHECKPOINT_EXIT_CODE, self.run_job()[0])
        self.assertEqual("kept\n", self.checkpoint.read_text())
        self.assertEqual([], self.queries)

    def test_a_checkpoint_given_as_a_uri_is_refused_before_anything_is_made(self) -> None:
        here = Path.cwd()
        os.chdir(self.folder)
        self.addCleanup(os.chdir, here)
        before = sorted(self.folder.iterdir())
        code, _, errors = self.run_job(STREAM_CHECKPOINT_DIR=f"file:{self.folder}/target")
        self.assertEqual(CHECKPOINT_EXIT_CODE, code)
        self.assertEqual(results.line("stream_features_checkpoint_format"), errors)
        self.assertEqual(before, sorted(self.folder.iterdir()))


class MarkOwnershipTest(Job):
    """Only the job that holds a checkpoint's lock writes or removes that checkpoint's health mark."""

    def healthy(self, checkpoint: str | None = None) -> int:
        """The exit status of the service's health check, run with the environment that names the checkpoint."""
        with mock.patch.dict(os.environ, {"STREAM_CHECKPOINT_DIR": str(self.checkpoint) if checkpoint is None else checkpoint}):
            return health.main()

    def test_a_launch_that_never_holds_the_lock_leaves_the_writer_healthy(self) -> None:
        refused: tuple[tuple[str, int, dict[str, str]], ...] = (
            ("a setting that cannot be used", 2, {"STREAM_MAX_SECONDS": "invalid"}),
            ("a setting that is missing", 2, {"KAFKA_BOOTSTRAP": ""}),
            ("a checkpoint given as a URI", CHECKPOINT_EXIT_CODE, {"STREAM_CHECKPOINT_DIR": f"file:{self.checkpoint}"}),
            ("a second copy on the same checkpoint", IN_USE_EXIT_CODE, {}),
        )
        for label, status, settings in refused:
            with self.subTest(label), self.writer():
                started = len(self.queries)
                self.assertEqual(0, self.healthy())
                self.assertEqual(status, self.later_job(**settings)[0])
                self.assertEqual(0, self.healthy(), f"{label} removed the running writer's health mark")
                self.assertEqual(started, len(self.queries), "the refused launch started a query")

    def test_a_launch_whose_lock_cannot_be_taken_leaves_the_writer_healthy(self) -> None:
        with self.writer():
            with mock.patch("fcntl.flock", side_effect=OSError("locks are not available")):
                self.assertEqual(CHECKPOINT_EXIT_CODE, self.later_job()[0])
            self.assertEqual(0, self.healthy(), "a launch with no lock removed the running writer's health mark")

    def test_a_job_on_another_checkpoint_that_stops_leaves_the_writer_healthy(self) -> None:
        with self.writer():
            self.assertEqual(0, self.later_job(STREAM_CHECKPOINT_DIR=f"{self.folder}/other")[0])
            self.assertEqual(0, self.healthy(), "a job on another checkpoint removed the running writer's health mark")

    def test_a_job_on_another_checkpoint_never_refreshes_the_writer_s_mark(self) -> None:
        with self.writer():
            os.utime(self.mark, (1_000_000_000, 1_000_000_000))
            self.query(slices=3)
            self.assertEqual(0, self.later_job(STREAM_CHECKPOINT_DIR=f"{self.folder}/other")[0])
            self.assertTrue(self.mark.exists())
            self.assertEqual(1_000_000_000, self.mark.stat().st_mtime)

    def test_a_job_on_another_checkpoint_that_is_refused_after_its_lock_leaves_the_writer_healthy(self) -> None:
        other = self.folder / "older"
        (other / "state").mkdir(parents=True)
        with self.writer():
            self.assertEqual(CHECKPOINT_EXIT_CODE, self.later_job(STREAM_CHECKPOINT_DIR=str(other))[0])
            self.assertEqual(0, self.healthy())

    def test_the_check_reads_the_mark_of_the_checkpoint_that_its_environment_names_and_no_other(self) -> None:
        with self.writer():
            self.assertEqual(0, self.healthy())
            self.assertEqual(1, self.healthy(f"{self.folder}/other"))
            self.assertEqual(1, self.healthy(""))

    def test_a_checkpoint_reached_through_a_link_gets_a_mark_that_the_check_reads(self) -> None:
        self.checkpoint.mkdir()
        (self.folder / "alias").symlink_to(self.checkpoint)
        seen: list[int] = []
        query = self.query(slices=3)
        query.on_wait = lambda waits: seen.append(self.healthy(f"{self.folder}/alias"))
        self.assertEqual(0, self.run_job(STREAM_CHECKPOINT_DIR=f"{self.folder}/alias")[0])
        self.assertEqual(0, seen[-1])

    def test_a_holder_that_cannot_remove_an_earlier_mark_is_refused_with_fixed_text_before_its_query(self) -> None:
        self.assertEqual(0, self.run_job()[0])
        self.mark.mkdir(parents=True)
        code, output, errors = self.run_job()
        self.assertEqual((CHECKPOINT_EXIT_CODE, "", "stream_features: the checkpoint cannot be read\n"), (code, output, errors))
        self.assertEqual(1, len(self.queries), "only the first, accepted run started a query")
        self.assertTrue(self.mark.is_dir(), "what is not a mark is left as it is")

    def test_the_next_holder_removes_the_mark_that_a_killed_holder_left_before_anything_can_refuse_it(self) -> None:
        self.assertEqual(0, self.run_job()[0])
        refusals: tuple[tuple[str, int, str, Exception], ...] = (
            ("state of another format", CHECKPOINT_EXIT_CODE, "check_checkpoint", CheckpointFormatError("planted")),
            ("Nessie not reachable", 1, "open_client", NessieError("planted")),
        )
        for label, status, name, error in refusals:
            with self.subTest(label):
                self.mark.touch()
                with mock.patch.object(stream_features, name, side_effect=error):
                    self.assertEqual(status, self.run_job()[0])
                self.assertFalse(self.mark.exists(), "a killed holder's mark would let the next one look healthy before its query runs")


class FixedOutputTest(Job):
    def test_a_stop_signal_ends_the_job_with_one_fixed_line_and_no_value_of_the_query_s_progress(self) -> None:
        self.assertEqual((0, STOPPED_LINE, ""), self.run_job())

    def test_a_bounded_run_ends_with_the_same_fixed_line(self) -> None:
        self.assertEqual((0, STOPPED_LINE, ""), self.run_job(STREAM_MAX_SECONDS="0.000001"))

    def test_a_failed_query_shows_its_type_and_no_value(self) -> None:
        self.query("fail")
        self.assertEqual((1, "", "stream_features: the query failed\n"), self.run_job())


class HealthEndTest(Job):
    def test_the_mark_is_gone_before_a_query_whose_wait_ended_is_stopped(self) -> None:
        for ending, expected in (("stop", 0), ("fail", 1), ("end", 1)):
            with self.subTest(ending):
                self.session_marked.clear()
                query = self.query(ending, slices=3)
                self.assertEqual(expected, self.run_job()[0])
                self.assertTrue(query.beaten, "the case never had a mark to remove")
                self.assertEqual(([False], [False]), (query.marked_at_stop, self.session_marked))
                self.assertFalse(self.mark.exists())

    def test_a_mark_that_cannot_be_removed_fails_the_run_and_still_stops_the_query_and_the_session(self) -> None:
        query = self.query()
        # A checkpoint of this job already, so the start removes an earlier mark (the first call) and the end's removal (the second) is the one that fails.
        self.mark.parent.mkdir(parents=True, exist_ok=True)
        (self.mark.parent / STATE_FORMAT_FILE).write_text(checkpoint_key() + "\n")
        with mock.patch.object(health, "clear", side_effect=[None, PermissionError("denied")]):
            code, output, errors = self.run_job()
        self.assertEqual((1, "", "stream_features: the query failed\n"), (code, output, errors))
        self.assertEqual(1, len(query.marked_at_stop))
        self.assertEqual(1, len(self.session_marked))


if __name__ == "__main__":
    unittest.main()
