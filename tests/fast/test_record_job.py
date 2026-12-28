"""The launch of the record job from the code location, and the images that carry it.

The job starts as a one-off of the Spark service of its workload, in the one Spark slot, through the service's own entry point. These tests run with
``tests/fast/spark_engine.py``, a stand-in for the Docker engine.

Failure modes covered here, each with a passing control:

- The load goes on to copy and branch while a Spark container is alive (the slot is held, or a Spark service runs).
- The job starts under another workload, with another entry point, outside the one slot, with a staged volume or without its memory limit.
- A job past its deadline is read as a success or stays on the engine; a launch that cannot start is not a failure of the load.
- The Spark image or the Dagster image lacks a module that the job or the load imports, so only a run on the host would show it.
"""

from __future__ import annotations

import unittest
from collections.abc import Collection
from pathlib import Path
from unittest import mock

from scripts import results
from scripts.ingestion.record_job import ComposeRecordJob
from scripts.ingestion.record_load import JobReply, LoadError
from scripts.process import TimeoutExpired
from scripts.stack import spark_slot as slot
from scripts.stack.groups import Settings, rendered_environment
from scripts.stack.job_workloads import JOB_WORKLOADS
from scripts.stack.limits import load_limits
from tests.fast.spark_engine import SLOT_NAME, Engine, finishes
from tests.fast.test_replay_image import ignore_rules, imported_files
from tests.fast.test_spark_bronze_image import DOCKERFILE as SPARK_DOCKERFILE
from tests.fast.test_spark_bronze_image import IGNORE_FILE, image_problems
from tests.fast.test_table_checks_image import DOCKERFILE as DAGSTER_DOCKERFILE
from tests.fast.test_table_checks_image import copied
from tests.fast.test_table_checks_image import imported_files as dagster_imported_files

ROOT = Path(__file__).resolve().parents[2]
PLAN = '{"format": "record_load_plan_1"}'


class LauncherCase(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = Engine()
        self.started = self.enterContext(mock.patch.object(slot, "run_command", side_effect=self.engine.run_command))

    settings = Settings(compose_directory=ROOT / "compose", project="stack_example", host_env=Path("/opt/stack/compose/host.env"))

    def job(self, running: Collection[str] = ()) -> ComposeRecordJob:
        return ComposeRecordJob(self.settings, 77, running=lambda _: running)


class RunTest(LauncherCase):
    def test_control_the_job_runs_in_the_records_service_in_the_one_slot_with_its_plan_as_one_argument(self) -> None:
        self.engine.on_start = finishes(0, "RESULT {}\n", results.line("exited_0"))
        reply = self.job().run(PLAN)
        self.assertEqual(JobReply(0, "RESULT {}\n"), reply)
        (launch,) = self.engine.launches()
        self.assertEqual("records", JOB_WORKLOADS["record_load"])
        self.assertEqual(["spark_records", "record_load", "--plan", PLAN], launch[-4:])
        self.assertIn("--profile batch_records run --no-TTY --no-deps", " ".join(launch))
        self.assertEqual(SLOT_NAME, launch[launch.index("--name") + 1])
        for word in ("--entrypoint", "--volume", "--user"):
            self.assertNotIn(word, launch)
        (call,) = [call for call in self.started.call_args_list if call.args[1][0] == "compose"]
        self.assertEqual(77, call.kwargs["timeout"])
        expected = rendered_environment(self.settings, load_limits(ROOT / "compose" / "limits.yml"))["MEM_LIMIT_SPARK_RECORDS"]
        self.assertEqual(expected, call.kwargs["env"]["MEM_LIMIT_SPARK_RECORDS"])
        self.assertEqual({}, self.engine.boxes, "the job's container is removed")

    def test_the_exit_code_of_the_job_is_the_reply(self) -> None:
        self.engine.on_start = finishes(4, "", "record_load: branch_not_at_base")
        self.assertEqual(JobReply(4, ""), self.job().run(PLAN))

    def test_a_job_past_its_deadline_is_the_timeout_reply_and_leaves_no_container(self) -> None:
        self.engine.on_start = lambda engine, box: (_ for _ in ()).throw(TimeoutExpired("docker", 77))
        self.assertEqual(JobReply(124, ""), self.job().run(PLAN))
        self.assertEqual({}, self.engine.boxes)

    def test_a_job_that_cannot_take_the_slot_is_a_load_failure_and_starts_nothing(self) -> None:
        self.engine.hold()
        with self.assertRaisesRegex(LoadError, "does not start"):
            self.job().run(PLAN)
        self.assertEqual([], self.engine.launches())
        self.assertEqual(1, len(self.engine.boxes), "the other launch's container is left as it is")


class IdleTest(LauncherCase):
    def test_control_a_free_slot_with_no_spark_service_is_idle_and_nothing_is_started(self) -> None:
        self.job(running={"nessie", "dagster_daemon"}).require_idle()
        self.assertEqual([], self.engine.launches())

    def test_a_container_with_the_slot_s_name_is_not_idle_and_shows_the_slot_s_closed_code(self) -> None:
        self.engine.hold(state="exited")
        with self.assertRaisesRegex(LoadError, "^the record job cannot start: SlotBusy: spark_slot_busy$"):
            self.job().require_idle()

    def test_a_live_spark_service_is_not_idle_and_shows_the_slot_s_closed_code(self) -> None:
        with self.assertRaisesRegex(LoadError, "^the record job cannot start: SlotBusy: spark_slot_busy$"):
            self.job(running={"spark_silver"}).require_idle()

    def test_an_engine_that_cannot_be_read_is_not_idle(self) -> None:
        with mock.patch.object(slot, "run_command", side_effect=FileNotFoundError("docker")), self.assertRaises(LoadError):
            self.job().require_idle()


def job_sources() -> list[str]:
    return ["spark/jobs/record_load.py"]


def dagster_gaps(text: str) -> list[str]:
    """The project modules that the record load's Dagster step imports and the Dagster image does not copy."""
    return sorted(dagster_imported_files("orchestration/surgical_risk/record_load.py") - copied(text))


class ImageTest(unittest.TestCase):
    def test_every_module_that_the_job_imports_is_in_the_spark_image(self) -> None:
        needed = imported_files(job_sources())
        for path in ("spark/record_load.py", "spark/table_checks.py", "casefile/s3_store.py", "scripts/ingestion/record_definitions.py"):
            self.assertIn(path, needed)
        self.assertEqual([], image_problems(SPARK_DOCKERFILE.read_text(), ignore_rules(IGNORE_FILE.read_text()), needed))

    def test_every_module_that_the_load_s_dagster_step_imports_is_in_the_dagster_image(self) -> None:
        text = DAGSTER_DOCKERFILE.read_text()
        self.assertEqual([], dagster_gaps(text))
        for old in ("ingestion/record_job.py", " record_load.py "):
            with self.subTest(old):
                self.assertIn(old, text)
                self.assertNotEqual([], dagster_gaps(text.replace(old, " ")), "a missing module is named")


if __name__ == "__main__":
    unittest.main()
