"""Round 20: every Spark job that a gated runner starts turns Spark's console progress bar off, and a job answer with a progress line stays unproved.

Spark's console progress bar writes carriage returns to the job's error output. The gate's one launcher keeps them (rule G1), so a job's later line, the
wrote line, does not start a line and its answer is unproved (rule S8). Each gated runner therefore starts its Spark jobs with
``PYSPARK_SUBMIT_ARGS=--conf spark.ui.showConsoleProgress=false pyspark-shell`` in the container's environment (``tests/e2e/spark_launch.py``), which
PySpark adds to its ``spark-submit`` command, and the whole-line reads stay strict: a carriage return in the job's lines still proves no branch.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import results
from tests.fast import proven_gate as gate
from tests.fast import run_minimal, run_registry
from tests.fast.runner_import import import_runner

RUN_HEX = "abcd0123"
PROJECT = f"p-{RUN_HEX}"
# The setting, as the container's environment must hold it: one ``--env`` option before the service or the image.
SETTING = "PYSPARK_SUBMIT_ARGS=--conf spark.ui.showConsoleProgress=false pyspark-shell"
HASH = "c" * 64
# Spark's console progress bar on the error output, as the lead's run on real Docker recorded its shape: carriage returns and no newline.
PROGRESS = (
    "\r[Stage 0:>                                                          (0 + 0) / 1]\r\r[Stage 0:>                                          (0 + 1) / 1]\r"
)


class Captured(Exception):
    """Raised by a stand-in launcher with the words that the runner would start."""

    def __init__(self, words: Sequence[str]) -> None:
        super().__init__("captured")
        self.words = list(words)


def capture_launch(_run: Any, command: Sequence[str], *_args: Any, **_options: Any) -> Any:
    raise Captured(command)


def capture_one_off(_registry: Any, _entry: Any, words: Sequence[str], **_options: Any) -> Any:
    raise Captured(words)


class ProgressOff(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="progress_off_")))
        self.catalog = import_runner("catalog_proof")
        self.retention = import_runner("snapshot_retention")
        self.decode = import_runner("bronze_decode")
        self.clinical = import_runner("bronze_clinical_lab")

    def pair(self) -> tuple[run_registry.Registry, run_minimal.MinimalRecord]:
        folder = Path(tempfile.mkdtemp(dir=self.root))
        registry = run_registry.Registry(folder, RUN_HEX, gated=True)
        record = run_minimal.MinimalRecord("progress", "progress", "progress", sources=(), gated={})
        record.bind(registry)
        return registry, record

    def words_of(self, start: Callable[[], Any]) -> list[str]:
        """The words that ``start`` hands its launcher: the slot launcher of a Compose one-off or the gate's one-off."""
        with self.assertRaises(Captured) as caught:
            start()
        return caught.exception.words

    def assert_progress_off(self, words: Sequence[str], before: str) -> None:
        """The words set the environment once with ``--env`` and the setting, before ``before`` (the service or the image that the container runs)."""
        pairs = [index for index in range(len(words) - 1) if words[index] == "--env" and words[index + 1] == SETTING]
        self.assertEqual(1, len(pairs), f"the launch does not set {SETTING!r} once: {words}")
        self.assertLess(pairs[0], words.index(before), "the setting comes after the service or the image, where it is no option of the container")

    def catalog_stack(self) -> Any:
        _, record = self.pair()
        return self.catalog.Stack(self.catalog.Local(self.root, self.root, PROJECT), record)

    # Every Spark job that a gated runner starts carries the setting.

    def test_the_catalog_proof_job_and_branch_read_turn_the_progress_bar_off(self) -> None:
        # The job (local and on the host: the same words) is also the write of the snapshot retention run (``Retention.job_answer``).
        stack = self.catalog_stack()
        service = self.catalog.service_of(self.catalog.SPARK_JOB)
        with mock.patch.object(self.catalog, "launch_in_slot", capture_launch):
            self.assert_progress_off(self.words_of(lambda: stack.job(["--branch", "b", "--base", "main", "--rows", "1"])), service)
            self.assert_progress_off(self.words_of(lambda: stack.read_branch("b", 1, HASH)), service)

    def test_the_snapshot_retention_spark_one_offs_turn_the_progress_bar_off(self) -> None:
        retention = object.__new__(self.retention.Retention)
        retention.stack = self.catalog_stack()
        service = self.retention.service_of("table_maintenance")
        with mock.patch.object(self.retention, "launch_in_slot", capture_launch):
            self.assert_progress_off(self.words_of(lambda: retention.python_job("print(1)")), service)
            self.assert_progress_off(self.words_of(lambda: retention.maintenance("--table", "t")), service)

    def test_the_bronze_decoder_job_and_its_one_offs_turn_the_progress_bar_off(self) -> None:
        registry, _ = self.pair()
        run = object.__new__(self.decode.Run)
        run.compose_dir, run.project, run.registry, run.containers = self.root, PROJECT, registry, 0
        service = self.decode.service_of(self.decode.JOB)
        with mock.patch.object(self.decode, "launch_in_slot", capture_launch):
            self.assert_progress_off(self.words_of(lambda: run.job(["--case", "1"])), service)
            self.assert_progress_off(self.words_of(lambda: run.job(["--case", "1"], entrypoint_script="/out/script.py")), service)
        with mock.patch.object(gate, "one_off", capture_one_off):
            self.assert_progress_off(self.words_of(lambda: run.container("synthetic-spark-image", [], ["-c", "print(1)"])), "synthetic-spark-image")

    def test_the_bronze_clinical_and_laboratory_job_turns_the_progress_bar_off(self) -> None:
        registry, record = self.pair()
        stack = self.clinical.Stack(self.root, record, registry, PROJECT, "synthetic-spark-image")
        with mock.patch.object(gate, "one_off", capture_one_off), mock.patch.object(self.clinical, "spark_memory_flag", return_value="1g"):
            self.assert_progress_off(self.words_of(lambda: stack.start("spark.bronze_clinical_lab_run", ["--branch", "b"])), "synthetic-spark-image")
            self.assert_progress_off(self.words_of(lambda: stack.start("unused", [], python_helper=True)), "synthetic-spark-image")

    # The reads stay strict: a progress line before the end row leaves the branch pending (fail closed).

    def test_a_job_answer_whose_error_output_holds_a_progress_line_before_the_end_row_stays_pending(self) -> None:
        catalog = self.catalog
        branch, rows = "proof_1_synthetic", 1
        reply = {
            "branch": branch, "branch_hash": HASH, "table": catalog.TABLE, "rows": rows, "memory_limit_mib": 1, "python_version": "3.14.0",
            "uid": 1, "snapshot_id": 3, "spark_version": "4.1.4", "jvm_max_heap_mib": 1,
        }  # fmt: skip
        out = "RESULT " + json.dumps(reply) + "\n"
        created, ended = results.line("catalog_proof_branch_created"), results.line("exited_0")
        for label, err, state in (
            ("no progress line", created + ended, gate.State.CLAIMED),
            ("progress before the end row", created + PROGRESS + ended, gate.State.PENDING),
            ("end row ended by a carriage return", created + ended.removesuffix("\n") + "\r\n", gate.State.PENDING),
            ("progress before the created row", PROGRESS + created + ended, gate.State.PENDING),
        ):
            with self.subTest(case=label):
                self.assertEqual(state, catalog.job_answer(0, out, err, branch, rows).state)


if __name__ == "__main__":
    unittest.main()
