"""Rule E9 (lead, Dec 9 2026): the runners that read the reply of a job, a command or a GraphQL server credit only what ``scripts/reply_reader.py`` passes. Each
case is a reply that the third rejection of the error table reproduced against a runner (the register of its review, synthetic values only): the catalog proof,
the retention runner, the Dagster runners and the group runner. The runners are Git-ignored, so a class is skipped where its runner is not present."""

from __future__ import annotations

import contextlib
import json
import re
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.reply_reader import Invalid, process_reply
from tests.fast import proven_gate, run_registry
from tests.fast import test_refusal_runner_checks as refusal_checks
from tests.fast.closed_reply import job_document
from tests.fast.host_nessie_stand_in import HostNessie
from tests.fast.runner_import import import_runner, present
from tests.fast.test_runner_minimal_runners import SKIPPED, minimal
from tests.fast.whole_reply import make_refusal

SUCCESS = results.line("exited_0")
CREATED = results.line("catalog_proof_branch_created")
CONFLICT = results.line("catalog_proof_nessie_refused_the_branch")
RUN = "0a1b2c3d"
BRANCH = f"synthetic_{RUN}"
PRODUCT = {
    "branch": "synthetic_branch",
    "branch_hash": "a" * 64,
    "table": "synthetic_table",
    "rows": 2,
    "memory_limit_mib": 4,
    "python_version": "3.14.10",
    "uid": 10100,
    "snapshot_id": 7,
    "spark_version": "4.1.4",
    "jvm_max_heap_mib": 4,
}


def result_line(document: dict[str, Any]) -> str:
    return f"RESULT {json.dumps(document)}\n"


JOB_PRODUCT = {"branch": "synthetic_branch", "snapshot_id": 7}


@unittest.skipUnless(present("gold_dimensions") and present("silver_cases"), SKIPPED)
class StackJobsReadTheWholeReply(unittest.TestCase):
    """A job of the Silver stack and of its Gold adapter credits the product on its standard output only with the whole reply of the job (rule E9.7): a
    refusal row, a traceback or no row on standard error beside the exit status 0 is no pass, and the run's own record holds one fixed failure."""

    def job(self, kind: str, status: int, out: str, err: str) -> tuple[int, dict[str, Any]]:
        gold: Any = import_runner("gold_dimensions")
        base = gold.base
        record = mock.MagicMock()
        form = {"branch": str, "snapshot_id": int}
        with tempfile.TemporaryDirectory() as folder:
            stack = (gold.GoldStack if kind == "gold" else base.Stack)(Path(folder), "synthetic", Path(folder), record)
            with (
                mock.patch.object(base.Stack, "run", return_value=(status, out, err)),
                mock.patch.object(base.Stack, "sending", return_value=lambda: None),
                mock.patch.object(base, "access_folders", return_value=[]),
                mock.patch.object(base, "launch_in_slot", side_effect=lambda run, command, limit, on_start=None: run(command, limit)),
                mock.patch.object(base.host_mode, "stack_env_files", return_value=[]),
            ):
                code, product, _, _ = stack.job(["--branch", "synthetic_branch"], reply=form)
        return code, product

    def test_a_whole_reply_credits_its_product(self) -> None:
        for kind in ("gold", "silver"):
            with self.subTest(kind):
                self.assertEqual((0, JOB_PRODUCT), self.job(kind, 0, result_line(JOB_PRODUCT), SUCCESS))

    def test_a_product_beside_a_refusal_row_a_traceback_a_second_row_a_cut_row_or_no_row_is_no_pass(self) -> None:
        trace = "Traceback (most recent call last):\nRuntimeError: synthetic\n"
        for kind in ("gold", "silver"):
            for label, error in (
                ("a refusal row", results.line("gold_dimensions_empty_source")),
                ("a refusal row and a success row", results.line("gold_dimensions_empty_source") + SUCCESS),
                ("a traceback", trace),
                ("a traceback before the row", trace + SUCCESS),
                ("two success rows", SUCCESS + SUCCESS),
                ("a cut row", SUCCESS.removesuffix("\n")),
                ("no row", ""),
            ):
                with self.subTest(kind=kind, label=label):
                    self.assertEqual((1, {}), self.job(kind, 0, result_line(JOB_PRODUCT), error))

    def test_a_product_whose_last_line_is_cut_is_no_pass(self) -> None:
        for kind in ("gold", "silver"):
            with self.subTest(kind):
                self.assertEqual((1, {}), self.job(kind, 0, result_line(JOB_PRODUCT).removesuffix("\n"), SUCCESS))


@unittest.skipUnless(present("catalog_proof"), SKIPPED)
class CatalogProofReads(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("catalog_proof")
        self.product = {**PRODUCT, "table": self.runner.TABLE}

    def run_job(self, said: Callable[[dict[str, Any]], str], error: str) -> tuple[int, proven_gate.Proven, bool]:
        """The runner's ``run_job`` over a stand-in Nessie, for a job that makes and writes its branch, prints ``said`` of its true product and ``error``: the
        exit code, what the answer proved and whether the run's registry then owns the branch."""
        nessie = HostNessie()
        nessie.commit("main", nessie.head("main"), "seed", [self.runner.put_namespace("catalog_proof")])
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reply_catalog_"))), RUN)
        record = minimal(self.runner, "catalog_proof")
        record.bind(registry)

        def job(*_: Any) -> tuple[int, str, str, float]:
            nessie.create_branch(BRANCH, "main")
            nessie.commit(BRANCH, nessie.head(BRANCH), "write", [self.runner.put_namespace("catalog_proof", "write")])
            return 0, said({**self.product, "branch": BRANCH, "branch_hash": nessie.head(BRANCH)}), error, 0.0

        proof = self.runner.Proof(SimpleNamespace(job=job), nessie, SimpleNamespace(), record, registry, "main")
        code, answer, _ = proof.run_job(BRANCH, 2)
        if answer.owned:
            self.assertEqual(nessie.head(BRANCH), answer.head)
        return code, answer, registry.owns(proof.entries_by_name[BRANCH])

    def test_a_branch_is_confirmed_from_the_product_of_a_whole_reply_only(self) -> None:
        code, answer, owned = self.run_job(result_line, CREATED + SUCCESS)
        self.assertEqual((0, True, True), (code, answer.owned, owned))

    def test_no_branch_is_confirmed_beside_a_conflicting_second_row_a_cut_row_or_a_foreign_line(self) -> None:
        for label, error in (
            ("a refusal and a success row", CONFLICT + SUCCESS),
            ("a refusal alone", CONFLICT),
            ("a cut success row", SUCCESS[:-1]),
            ("a traceback before the row", "Traceback\n" + SUCCESS),
            ("no row", ""),
            ("a cut success row after the created row", CREATED + SUCCESS[:-1]),
            ("a refusal and a success row after the created row", CREATED + CONFLICT + SUCCESS),
        ):
            with self.subTest(label):
                _, answer, owned = self.run_job(result_line, error)
                self.assertEqual((False, {}, False), (answer.owned, answer.document, owned))

    def test_the_last_of_two_result_lines_is_no_product(self) -> None:
        _, answer, owned = self.run_job(lambda product: result_line(product) + result_line({**product, "snapshot_id": 8}), CREATED + SUCCESS)
        self.assertEqual((False, {}, False), (answer.owned, answer.document, owned))
        self.assertEqual({}, job_document(0, result_line(self.product) + result_line(self.product), SUCCESS, row="exited_0"))
        self.assertEqual({}, job_document(0, result_line(self.product).removesuffix("\n"), SUCCESS, row="exited_0"))
        self.assertEqual(self.product, job_document(0, result_line(self.product), SUCCESS, row="exited_0"))
        self.assertEqual({}, job_document(0, result_line(self.product), "", row="exited_0"), "the standard output alone is no reply")


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class RetentionReads(unittest.TestCase):
    def write(self, said: Callable[[dict[str, Any]], str], error: str) -> tuple[bool, dict[str, Any] | None, Any]:
        """The runner's ``write`` over a stand-in Nessie, for a job that makes and writes its branch, prints ``said`` of its true product and ``error``:
        whether main moved, the reply that the runner took (None when it refused) and the run's instance."""
        runner: Any = import_runner("snapshot_retention")
        nessie = HostNessie()
        nessie.commit("main", nessie.head("main"), "seed", [runner.proof.put_namespace("catalog_proof")])
        before = nessie.head("main")
        subject = runner.Retention.__new__(runner.Retention)
        subject.nessie, subject.suffix, subject.entries, subject.snapshots, subject.merged, subject.kept = nessie, RUN, {}, {}, {}, []
        subject.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="reply_retention_"))), RUN)
        subject.record = minimal(runner, "snapshot_retention")
        subject.record.bind(subject.registry)

        def job(arguments: list[str]) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            nessie.create_branch(branch, "main")
            nessie.commit(branch, nessie.head(branch), "write", [runner.proof.put_namespace("catalog_proof", "write")])
            return 0, said({**PRODUCT, "branch": branch, "table": runner.TABLE, "branch_hash": nessie.head(branch)}), error, 0.0

        subject.stack = SimpleNamespace(job=job)
        accepted = None
        with contextlib.suppress(RuntimeError):
            _, accepted = subject.write(2)
        return nessie.head("main") != before, accepted, subject

    def test_the_merge_takes_the_one_product_of_a_whole_reply(self) -> None:
        merged, accepted, subject = self.write(result_line, CREATED + SUCCESS)
        self.assertTrue(merged)
        self.assertEqual({"rows": 2, "snapshot_id": 7}, {name: (accepted or {})[name] for name in ("rows", "snapshot_id")})
        self.assertEqual({2: 7}, subject.snapshots)

    def test_nothing_is_merged_from_the_last_of_two_products_or_beside_a_conflicting_reply(self) -> None:
        def two(product: dict[str, Any]) -> str:
            return result_line({**product, "branch": "synthetic_other_branch", "branch_hash": "c" * 64, "snapshot_id": 5}) + result_line(product)

        for label, said, error in (
            ("two products", two, CREATED + SUCCESS),
            ("a refusal and a success row", result_line, results.line("catalog_proof_catalog_error") + SUCCESS),
            ("a refusal and a success row after the created row", result_line, CREATED + results.line("catalog_proof_catalog_error") + SUCCESS),
            ("no row", result_line, ""),
            ("a success row with no created row", result_line, SUCCESS),
            ("a product that is not whole", lambda product: result_line({"branch_hash": product["branch_hash"]}), CREATED + SUCCESS),
        ):
            with self.subTest(label):
                merged, accepted, subject = self.write(said, error)
                self.assertEqual((False, None, {}), (merged, accepted, subject.snapshots))
                self.assertIn(subject.branch_of(2), subject.nessie.references, "the branch that holds the write is kept")


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class RetentionTagStepReads(unittest.TestCase):
    """The tag step of the retention runner is credited by the whole reply of the command and its one product line, never by a word in its output."""

    def case(self, change: Callable[[list[tuple[int, str, str]]], list[tuple[int, str, str]]]) -> list[bool]:
        """The verdicts of the first tag and of its rerun. ``change`` gives the replies of the tag command from its whole ones: the first tag, the rerun and the
        tag of run B."""
        probe = refusal_checks.TagRefusals()
        self.addCleanup(probe.doCleanups)
        found = probe.drive(probe.real(), receipts=change)
        return [found["tag step"], found["tag step rerun"]]

    def test_the_whole_reply_with_its_product_line_is_credited(self) -> None:
        self.assertEqual([True, True], self.case(lambda whole: whole))

    def test_a_word_in_noisy_output_beside_a_traceback_or_no_row_is_not_credited(self) -> None:
        trace = "Traceback (most recent call last):\nRuntimeError: synthetic\n"

        def noise(_: str) -> str:
            return "noise tagged wrong\n"

        def same(line: str) -> str:
            return line

        replies: tuple[tuple[str, Callable[[str], str], str], ...] = (
            ("a word in a noise line, a traceback", noise, trace),
            ("a word in a noise line, a success row", noise, SUCCESS),
            ("the product line, a traceback", same, trace),
            ("the product line, no row", same, ""),
            ("a cut product line", lambda line: line.removesuffix("\n"), SUCCESS),
            ("another run's tag", lambda line: line.replace(": run-a", ": run-z"), SUCCESS),
            ("another hash", lambda line: re.sub(r"[0-9a-f]{64}", "c" * 64, line), SUCCESS),
        )
        for label, product, error in replies:

            def changed(whole: list[tuple[int, str, str]], product: Callable[[str], str] = product, error: str = error) -> list[tuple[int, str, str]]:
                return [(0, product(whole[0][1]), error), *whole[1:]]

            with self.subTest(label):
                self.assertFalse(self.case(changed)[0])
        self.assertFalse(self.case(lambda whole: [whole[0], (0, "noise unchanged\n", "unexpected\n"), whole[2]])[1])
        self.assertFalse(self.case(lambda whole: [whole[0], whole[0], whole[2]])[1], "a rerun says unchanged, not tagged")


@unittest.skipUnless(present("stack_dagster"), SKIPPED)
class DagsterReads(unittest.TestCase):
    def stack(self, answer: dict[str, Any] | str) -> Any:
        runner: Any = import_runner("stack_dagster")
        stack = runner.Stack.__new__(runner.Stack)
        text = answer if isinstance(answer, str) else json.dumps(answer)
        stack.exchange = mock.Mock(return_value=(200, text))
        return stack

    def test_the_step_errors_are_read_from_an_event_connection_only(self) -> None:
        event = {
            "__typename": "ExecutionStepFailureEvent",
            "message": "synthetic step failed",
            "error": {"message": "synthetic refusal", "stack": [], "causes": []},
        }
        whole = {"data": {"logsForRun": {"__typename": "EventConnection", "events": [event]}}}
        self.assertEqual({"synthetic refusal"}, self.stack(whole).step_errors("synthetic_run"))
        union = {"data": {"logsForRun": {"__typename": "PythonError", "events": [event]}}}
        self.assertEqual(set(), self.stack(union).step_errors("synthetic_run"))
        incomplete = {"data": {"logsForRun": {"__typename": "EventConnection", "events": [{"__typename": "ExecutionStepFailureEvent", "message": "x"}]}}}
        self.assertEqual(set(), self.stack(incomplete).step_errors("synthetic_run"))
        self.assertEqual(set(), self.stack({**whole, "errors": []}).step_errors("synthetic_run"))

    def test_a_launch_under_an_error_union_or_beside_a_repeated_key_names_no_run(self) -> None:
        runner: Any = import_runner("stack_dagster")
        shape = runner.LAUNCH_SHAPE
        stack = self.stack({"data": {"launchRun": {"__typename": "PythonError", "run": {"runId": "synthetic_run"}}}})
        self.assertEqual({}, stack.answer("mutation", shape))
        twice = '{"data":{"launchRun":{"__typename":"PythonError"}},"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"runId":"synthetic_run"}}}}'
        self.assertEqual({}, self.stack(twice).answer("mutation", shape))
        whole = {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "synthetic_run"}}}}
        self.assertEqual("synthetic_run", self.stack(whole).answer("mutation", shape)["launchRun"]["run"]["runId"])


@unittest.skipUnless(present("stack_jobs_records"), SKIPPED)
class JobsRecordsReads(unittest.TestCase):
    def launch(self, text: str) -> str:
        runner: Any = import_runner("stack_jobs_records")
        connection = mock.Mock()
        connection.getresponse.return_value = SimpleNamespace(status=200, read=lambda: text.encode())
        stack = runner.Stack.__new__(runner.Stack)
        stack.port = 3000
        with mock.patch.object(runner.http.client, "HTTPConnection", return_value=connection):
            return str(stack.launch("lineage_proof_job"))

    def test_a_launch_is_read_only_from_a_whole_answer_of_its_success_type(self) -> None:
        success = {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "synthetic_run"}}}
        self.assertEqual("synthetic_run", self.launch(json.dumps({"data": success})))
        self.assertEqual("", self.launch(json.dumps({"data": {"launchRun": {"__typename": "PythonError", "run": {"runId": "synthetic_run"}}}})))
        self.assertEqual("", self.launch('{"data":{"launchRun":{"__typename":"PythonError"}},"data":' + json.dumps(success) + "}"))
        self.assertEqual("", self.launch(json.dumps({"data": success, "errors": []})))


@unittest.skipUnless(present("ingestion_host"), SKIPPED)
class IngestionHostReads(unittest.TestCase):
    def test_a_run_record_with_nested_error_data_is_no_whole_run(self) -> None:
        runner: Any = import_runner("ingestion_host")
        item = {"__typename": "Run", "runId": "synthetic_run", "jobName": "table_checks_job", "status": "SUCCESS", "tags": [{"key": "k", "value": "v"}]}
        self.assertEqual(item, runner.whole("200", {"data": {"runOrError": item}}, "runOrError", "Run"))
        for label, changed in (
            ("a nested errors member", {**item, "errors": [{"message": "synthetic partial response"}]}),
            ("a missing field", {key: value for key, value in item.items() if key != "tags"}),
            ("a status that is no text", {**item, "status": 7}),
        ):
            with self.subTest(label):
                self.assertIsNone(runner.whole("200", {"data": {"runOrError": changed}}, "runOrError", "Run"))
        self.assertIsNone(runner.whole("200", {"data": {"runOrError": item}, "errors": []}, "runOrError", "Run"))
        self.assertIsNone(runner.whole("200", {"data": {"runOrError": {**item, "__typename": "PythonError"}}}, "runOrError", "Run"))

    def run_script(self, job_body: str, judge_body: str) -> str:
        """The host script that starts the job and pipes its reply to the judging command, run for real with two programs of this test."""
        runner: Any = import_runner("ingestion_host")
        job = [sys.executable, "-c", job_body]
        judge = [sys.executable, "-c", judge_body]
        done = subprocess.run(  # noqa: S603 - a fixed program of this test
            [sys.executable, "-c", runner.RUN_TABLE_CHECK_JOB_SCRIPT, "20", "20", json.dumps(job), json.dumps(judge)],
            capture_output=True,
            timeout=60,
            check=False,
        )
        return done.stdout.decode()

    # The judging program: the reply arrives as the bytes that the job wrote (base64 in the JSON), which it compares with the bytes of the case.
    JUDGE = (
        "import base64, json, sys\n"
        "reply = json.load(sys.stdin)\n"
        "same = (base64.b64decode(reply['stdout']), base64.b64decode(reply['stderr']), reply['exit_code']) == (b'a\\r\\xffb', b'x\\xfe\\r\\n', 0)\n"
        "sys.stdout.write('judged' if same else 'result_refused')\n"
        "sys.exit(0 if same else 1)\n"
    )

    def test_the_host_script_hands_the_judge_the_exact_bytes_of_the_job_s_two_streams(self) -> None:
        job = "import sys; sys.stdout.buffer.write(b'a\\r\\xffb'); sys.stderr.buffer.write(b'x\\xfe\\r\\n')"
        self.assertEqual("judged", self.run_script(job, self.JUDGE))

    def test_no_stream_of_the_host_scripts_is_decoded_with_replacement(self) -> None:
        runner: Any = import_runner("ingestion_host")
        for script in (runner.RUN_TABLE_CHECK_JOB_SCRIPT, runner.JUDGE_TABLE_CHECK_SCRIPT):
            self.assertNotIn('"replace"', script)
            self.assertNotIn("'replace'", script)

    def test_the_planted_spark_job_runs_through_the_launcher_and_its_reply_goes_through_reply_of(self) -> None:
        runner: Any = import_runner("ingestion_host")
        seen: list[list[str]] = []

        def run(words: list[str], timeout: float) -> tuple[int, str, str]:
            seen.append(words)
            return 0, "", ""

        with mock.patch.object(runner, "launch_in_slot", side_effect=lambda call, command, limit: call(command, limit)):
            runner.launch_table_check_job(run, ["docker", "compose"], "synthetic_project", "synthetic_folder")
        command = seen[0]
        self.assertEqual(["-m", "spark.launcher", "table_checks", "--staging", "/staging/synthetic_folder"], command[command.index("-m") :])
        self.assertIn("reply_of(", runner.JUDGE_TABLE_CHECK_SCRIPT)
        self.assertIn('"stderr"', runner.RUN_TABLE_CHECK_JOB_SCRIPT)


class GroupRunnerMake(unittest.TestCase):
    def test_make_is_credited_only_as_a_failure_with_its_own_status_and_the_refusal_that_its_own_call_carried(self) -> None:
        row = results.line("unknown_group")
        report = "make: *** [group-up] Error 1\n"
        self.assertEqual("unknown_group", make_refusal("", row + report, 2, "group-up"))
        for status in (0, 1, -9, -15):
            with self.subTest(status=status):
                self.assertIsNone(make_refusal("", row + report, status, "group-up"))
        self.assertEqual(Invalid(-9), process_reply("", row + report, -9))


if __name__ == "__main__":
    unittest.main()
