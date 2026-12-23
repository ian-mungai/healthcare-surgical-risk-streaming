"""A Spark job service runs a job only when the job's module is mapped to the service's workload, and its default command runs nothing.

Each of the four batch Spark services has the same entry point, ``python -m spark.launcher``, and the environment variable ``SPARK_WORKLOAD`` that names its
workload. The launcher refuses a job that ``scripts/stack/job_workloads.py`` does not map to that workload, before Spark starts, so a job cannot run under the
identity of another layer by a typed service name. With no job it prints its usage and exits 2, so a service that starts with no job starts no rewrite. The
checks run the real launcher in a child process, with no Spark in it, so a refusal that came too late would fail on the missing Spark.
"""

from __future__ import annotations

import io
import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from subprocess import CompletedProcess
from unittest import mock

from scripts import results
from scripts.process import run_command
from scripts.reply_reader import Invalid, process_reply
from scripts.stack.job_workloads import JOB_WORKLOADS, SERVICE_WORKLOADS, job_command, refusal_of, service_of
from spark import launcher
from tests.fast.test_spark_service import service

ROOT = Path(__file__).resolve().parents[2]
ENTRYPOINT = ["python", "-m", "spark.launcher"]


def launch(*arguments: str, workload: str | None = None) -> CompletedProcess[str]:
    """The real launcher in a child process. The child has no Spark, so a job module that started would fail by an exit status other than 2 or by an import."""
    environment = {key: value for key, value in os.environ.items() if key != launcher.WORKLOAD_VARIABLE}
    if workload is not None:
        environment[launcher.WORKLOAD_VARIABLE] = workload
    return run_command(sys.executable, ["-m", "spark.launcher", *arguments], timeout=60, cwd=ROOT, env=environment)


class RefusalTest(unittest.TestCase):
    def test_every_job_is_accepted_by_its_own_workload_and_by_no_other(self) -> None:
        for job, owner in JOB_WORKLOADS.items():
            for workload in ("records", "bronze", "silver", "gold", "maintenance", "stream"):
                with self.subTest(job=job, workload=workload):
                    self.assertEqual(None if workload == owner else "wrong_workload", refusal_of(job, workload))

    def test_a_job_that_is_not_mapped_a_missing_workload_and_a_job_that_is_not_a_name_are_refused(self) -> None:
        self.assertEqual("unknown_job", refusal_of("no_such_job", "bronze"))
        self.assertEqual("unknown_job", refusal_of("../jobs/silver_signals", "silver"))
        self.assertEqual("unknown_job", refusal_of("silver_signals.py", "silver"))
        self.assertEqual("no_workload", refusal_of("silver_signals", None))
        self.assertEqual("no_workload", refusal_of("silver_signals", ""))

    def test_the_reassignment_that_the_review_planted_is_refused_by_the_maintenance_service(self) -> None:
        self.assertEqual("wrong_workload", refusal_of("silver_signals", "maintenance"))
        self.assertEqual("wrong_workload", refusal_of("bronze_decode", "maintenance"))


class LauncherTest(unittest.TestCase):
    def test_with_no_job_it_prints_its_usage_runs_nothing_and_exits_2(self) -> None:
        with mock.patch("runpy.run_module") as started, redirect_stderr(io.StringIO()) as error:
            status = launcher.main([], {launcher.WORKLOAD_VARIABLE: "maintenance"})
        self.assertEqual(2, status)
        self.assertEqual("spark_launcher: usage\n", error.getvalue())
        started.assert_not_called()

    def test_a_mapped_job_runs_its_module_as_the_main_program_with_its_own_arguments(self) -> None:
        with mock.patch("runpy.run_module") as started, mock.patch("sys.argv", ["launcher"]):
            status = launcher.main(["table_maintenance", "--dry-run"], {launcher.WORKLOAD_VARIABLE: "maintenance"})
            argv = list(sys.argv)
        self.assertEqual(0, status)
        started.assert_called_once_with("spark.jobs.table_maintenance", run_name="__main__", alter_sys=True)
        self.assertEqual(["spark.jobs.table_maintenance", "--dry-run"], argv)

    def test_a_job_of_another_workload_is_refused_before_its_module_is_loaded_with_a_fixed_code_that_does_not_echo_the_job(self) -> None:
        with mock.patch("runpy.run_module") as started, redirect_stderr(io.StringIO()) as error:
            status = launcher.main(["silver_signals", "--branch", "secret_branch"], {launcher.WORKLOAD_VARIABLE: "maintenance"})
        self.assertEqual(2, status)
        self.assertEqual("spark_launcher: wrong_workload\n", error.getvalue())
        started.assert_not_called()

    def test_a_service_with_no_workload_runs_no_job(self) -> None:
        with mock.patch("runpy.run_module") as started, redirect_stderr(io.StringIO()) as error:
            status = launcher.main(["silver_signals"], {})
        self.assertEqual((2, "spark_launcher: no_workload\n"), (status, error.getvalue()))
        started.assert_not_called()


class JobErrorOutputTest(unittest.TestCase):
    """The one closed result table (owner, Dec 5 2026): everything that the job writes is held; it follows a job that succeeded, and every launch ends with
    one row of the table, the job's own row passed through unchanged, and the row's exit status. Descriptors 1 and 2, which the JVM inherits, are /dev/null
    while the job runs."""

    def run_job(self, ending: BaseException | None, row: str | None = None) -> tuple[list[str], str, BaseException | int]:
        live: list[str] = []

        def job(*_: object, **__: object) -> None:
            sys.stderr.write("table_maintenance: the job's own line\n")
            live.append(error.getvalue())
            if row is not None:
                sys.stderr.write(results.line(row))
            sys.stderr.write("a library warning\nan unfinished ")
            os.write(2, b"native output of the JVM\n")
            if ending is not None:
                raise ending

        with (
            mock.patch("runpy.run_module", side_effect=job),
            mock.patch("sys.argv", ["launcher"]),
            redirect_stdout(io.StringIO()) as shown,
            redirect_stderr(io.StringIO()) as error,
        ):
            try:
                outcome: BaseException | int = launcher.main(["table_maintenance"], {launcher.WORKLOAD_VARIABLE: "maintenance"})
            except SystemExit as leaving:
                outcome = leaving
        self.product = shown.getvalue()
        return live, error.getvalue(), outcome

    def test_a_job_that_returned_drops_its_error_lines_and_shows_its_row_alone_on_standard_error(self) -> None:
        live, text, outcome = self.run_job(None)
        self.assertEqual([""], live)
        self.assertEqual((0, results.line("exited_0"), ""), (outcome, text, self.product))

    def test_a_job_that_exited_with_0_drops_its_error_lines_and_shows_its_row_alone_on_standard_error(self) -> None:
        _, text, outcome = self.run_job(SystemExit(0))
        self.assertEqual((0, results.line("exited_0"), ""), (outcome, text, self.product))

    def test_a_job_that_exited_nonzero_shows_only_the_row_of_its_exit_status_and_keeps_it(self) -> None:
        _, text, outcome = self.run_job(SystemExit(3))
        self.assertEqual((3, results.line("exited_3")), (outcome, text))

    def test_the_job_s_own_row_and_its_status_pass_through_unchanged(self) -> None:
        _, text, outcome = self.run_job(SystemExit(1), row="table_maintenance_branches_in_flight")
        self.assertEqual((1, "table_maintenance: branches_in_flight\n"), (outcome, text))

    def test_a_job_that_showed_a_refusal_row_and_exited_0_keeps_its_status_0_and_shows_the_conflict_for_its_readers(self) -> None:
        # Owner Q2 (Dec 5 2026): the original exit status is preserved, including zero. The row of status 1 beside the status 0 is a conflict that every reader
        # of the reply refuses by rule E9 (``scripts.reply_reader.process_reply``): the launcher gives no status of its own for it.
        _, text, outcome = self.run_job(SystemExit(0), row="table_maintenance_branches_in_flight")
        self.assertEqual((0, results.line("table_maintenance_branches_in_flight")), (outcome, text))
        status = outcome if isinstance(outcome, int) else -1
        self.assertEqual(Invalid(status), process_reply("", text, status))

    def test_a_job_that_showed_a_success_row_and_then_exited_nonzero_keeps_its_status_and_shows_no_line(self) -> None:
        _, text, outcome = self.run_job(SystemExit(137), row="exited_0")
        self.assertEqual((137, results.line("exited_137")), (outcome, text))

    def test_an_exception_shows_only_the_row_of_its_class(self) -> None:
        _, text, outcome = self.run_job(RuntimeError("a library warning"))
        self.assertEqual((1, results.line(results.UNEXPECTED)), (outcome, text))

    def test_descriptors_1_and_2_and_the_streams_are_given_back(self) -> None:
        before = os.fstat(1), os.fstat(2)
        held = sys.stdout, sys.stderr
        self.run_job(RuntimeError("x"))
        self.assertTrue(os.path.samestat(before[0], os.fstat(1)))
        self.assertTrue(os.path.samestat(before[1], os.fstat(2)))
        self.assertEqual(held, (sys.stdout, sys.stderr))

    def child(self, body: str) -> CompletedProcess[str]:
        code = (
            "import os, sys, runpy, threading\n"
            "from spark import launcher\n"
            "from spark.session import start_deadline\n"
            "def job(*_a, **_k):\n" + "".join(f"    {line}\n" for line in body.splitlines()) + "runpy.run_module = job\n"
            "sys.exit(launcher.main(['table_maintenance'], {'SPARK_WORKLOAD': 'maintenance'}))\n"
        )
        return run_command(sys.executable, ["-c", code], timeout=60, cwd=ROOT)

    def test_a_child_launcher_sends_no_native_output_and_no_job_line_of_a_failed_job_to_either_stream(self) -> None:
        result = self.child(
            "os.write(1, b'native progress of the JVM\\n')\nos.write(2, b'native output of the JVM\\n')\n"
            "sys.stderr.write('table_maintenance: fixed\\n')\nraise SystemExit(4)"
        )
        self.assertEqual((4, "", results.line("exited_4")), (result.returncode, result.stdout, result.stderr))

    def test_a_child_launcher_shows_the_deadline_row_of_its_job_and_exits_124(self) -> None:
        result = self.child("sys.stderr.write('progress\\n')\nstart_deadline(0.02, 'table_maintenance')\nthreading.Event().wait(5)\nraise RuntimeError('late')")
        self.assertEqual((124, "", "table_maintenance: timeout\n"), (result.returncode, result.stdout, result.stderr))


class ChildProcessTest(unittest.TestCase):
    def test_the_default_command_of_each_service_prints_usage_and_exits_2_and_starts_nothing(self) -> None:
        for workload in SERVICE_WORKLOADS:
            with self.subTest(workload=workload):
                done = launch(workload=workload)
                self.assertEqual((2, "", "spark_launcher: usage\n"), (done.returncode, done.stdout, done.stderr))

    def test_the_planted_reassignment_a_silver_job_in_the_maintenance_service_exits_2_before_spark_starts(self) -> None:
        done = launch("silver_signals", "--branch", "x", workload="maintenance")
        self.assertEqual((2, "", "spark_launcher: wrong_workload\n"), (done.returncode, done.stdout, done.stderr))

    def test_a_job_with_no_service_workload_exits_2(self) -> None:
        done = launch("silver_signals")
        self.assertEqual((2, "spark_launcher: no_workload\n"), (done.returncode, done.stderr))


class ServiceFilesTest(unittest.TestCase):
    def test_every_service_has_the_one_entry_point_names_its_workload_and_sets_no_command(self) -> None:
        for workload in SERVICE_WORKLOADS:
            with self.subTest(workload=workload):
                job = service(f"spark_{workload}")
                self.assertEqual(ENTRYPOINT, job["entrypoint"])
                self.assertEqual(workload, job["environment"]["SPARK_WORKLOAD"])
                self.assertNotIn("command", job)

    def test_the_image_holds_the_launcher_and_the_map_it_reads(self) -> None:
        text = (ROOT / "spark" / "Dockerfile").read_text()
        self.assertIn("COPY scripts/stack/job_workloads.py /opt/jobs/scripts/stack/job_workloads.py", text)
        self.assertIn("COPY spark /opt/jobs/spark", text)
        self.assertTrue((ROOT / "spark" / "launcher.py").is_file())

    def test_a_launcher_names_the_job_after_the_service_and_never_overrides_the_entry_point(self) -> None:
        self.assertEqual(["spark_silver", "silver_reconcile", "--branch", "x"], job_command("silver_reconcile", "--branch", "x"))
        self.assertEqual("spark_silver", service_of("silver_reconcile"))


if __name__ == "__main__":
    unittest.main()
