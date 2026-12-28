"""The consumers of the result table credit only the one complete terminal result that they expect (owner, Dec 5 2026: "Error messages use one closed result
table"). Each case here is a reply that a check must not credit: the expected row beside a conflicting terminal row, an
unterminated row, a repeated result event, a kept result with a repeated key or a status that is not a whole number, a success code given as the reason of a
failure, and a direct comparison of a source call that the whole-reply scan must see. Every value is synthetic.
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.service import serve
from scripts import results
from tests.fast import docker_gate, inherited_workloads, whole_reply
from tests.fast import test_refusal_runner_checks as refusal_checks
from tests.fast import test_runner_gold_sealed as gold_sealed
from tests.fast import test_whole_reply as scan
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import import_runner
from tests.fast.test_replay_serve import RECORD, REFERENCE, program

CREATED = "catalog_proof_branch_created"


def line(code: str) -> str:
    return results.line(code)


def beside(expected: str, other: str = "unexpected_error") -> tuple[tuple[str, str], ...]:
    """The replies that hold the expected row and are no one complete terminal result of it."""
    row = line(expected)
    return (
        ("a conflicting terminal row before", line(other) + row),
        ("a conflicting terminal row after", row + line(other)),
        ("the same row twice", row * 2),
        ("no line break", row.removesuffix("\n")),
        ("a warning that the command does not show", line("spark_slot_left") + row),
        ("a traceback before the row", "Traceback (most recent call last):\n" + row),
        ("a line after the row", row + "Traceback\n"),
        ("an unterminated line after the row", row + "Traceback"),
    )


class Helpers(unittest.TestCase):
    def test_the_row_is_credited_only_as_the_one_complete_terminal_row(self) -> None:
        row = line("groups_up_started")
        self.assertEqual("groups_up_started", whole_reply.reply_row("", row, 0))
        self.assertEqual("groups_up_started", whole_reply.reply_row("held product\n", row, 0))
        self.assertEqual("groups_up_started", whole_reply.reply_row("", line(CREATED) + row, 0, {CREATED}))
        self.assertEqual((CREATED,), whole_reply.reply_warnings("", line(CREATED) + row, 0))
        for label, reply in beside("groups_up_started"):
            with self.subTest(label):
                self.assertIsNone(whole_reply.reply_row("", reply, 0))
        for other in ("", "\n", None, line(CREATED), line(CREATED) + line(CREATED)):
            with self.subTest(reply=other):
                self.assertIsNone(whole_reply.reply_row("", other, 0, {CREATED}))
        with self.assertRaises(ValueError):
            whole_reply.reply_row("", row, 0, {"unexpected_error"})

    def test_a_row_is_credited_only_when_its_status_is_the_exit_status_of_the_process(self) -> None:
        row = line("groups_up_started")
        for status in (1, 2, 75, 124, 255, -9):
            with self.subTest(status=status):
                self.assertIsNone(whole_reply.reply_row("", row, status))
        refusal = line("table_maintenance_branches_in_flight")
        self.assertEqual("table_maintenance_branches_in_flight", whole_reply.reply_row("", refusal, 1))
        self.assertIsNone(whole_reply.reply_row("", refusal, 0))

    def test_a_refusal_with_standard_output_is_no_refusal(self) -> None:
        refusal = line("table_maintenance_branches_in_flight")
        self.assertIsNone(whole_reply.reply_row("a product that was not held\n", refusal, 1))

    def test_a_whole_reply_takes_only_the_warnings_that_its_command_shows(self) -> None:
        reply = line(CREATED) + line("catalog_proof_memory_limit")
        status = results.TABLE["catalog_proof_memory_limit"].status
        self.assertEqual("catalog_proof_memory_limit", whole_reply.reply_row("", reply, status, {CREATED}))
        self.assertIsNone(whole_reply.reply_row("", reply, status))
        self.assertIsNone(whole_reply.reply_row("", "held progress\n" + line("catalog_proof_memory_limit"), status))
        self.assertIsNone(whole_reply.reply_row("", reply, status + 1, {CREATED}))

    def test_a_kept_record_has_each_key_once_and_values_of_the_exact_types(self) -> None:
        expected = {"outcome": "failed", "exit_code": 3}
        self.assertTrue(whole_reply.same_record(whole_reply.kept_record('{"outcome": "failed", "exit_code": 3}'), expected))
        for text in ('{"outcome": "failed", "exit_code": 3.0}', '{"outcome": "x", "outcome": "failed", "exit_code": 3}', '{"exit_code": NaN}'):
            with self.subTest(text=text):
                self.assertFalse(whole_reply.same_record(whole_reply.kept_record(text), expected))
        self.assertFalse(whole_reply.same_record({"exit_code": True}, {"exit_code": 1}))
        self.assertFalse(whole_reply.same_record({"exit_code": 0.0}, {"exit_code": 0}))
        self.assertFalse(whole_reply.same_record({"a": [{"b": 1.0}]}, {"a": [{"b": 1}]}))

    def test_a_result_event_is_logged_once_and_beside_no_other_result(self) -> None:
        def answer(*messages: str) -> str:
            events = [{"__typename": "LogMessageEvent", "runId": "run", "message": item} for item in messages]
            return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": events}}})

        wait = results.TABLE["groups_waits_memory"].advice
        other = results.TABLE["group_not_healthy"].advice
        healthy = "the group's services are running and healthy while the step runs"
        event = {"__typename": "LogMessageEvent", "runId": "run", "message": wait}
        self.assertTrue(whole_reply.same_event(answer("progress", wait), event))
        for label, messages in (("twice", (wait, wait)), ("another result after", (wait, other)), ("another result before", (other, wait))):
            with self.subTest(label):
                self.assertFalse(whole_reply.same_event(answer(*messages), event))
        self.assertTrue(whole_reply.same_event(answer(healthy), {**event, "message": healthy}))
        self.assertFalse(whole_reply.same_event(answer(healthy, healthy), {**event, "message": healthy}))
        self.assertFalse(whole_reply.same_event(answer(healthy, other), {**event, "message": healthy}))

    def test_an_answer_that_is_not_whole_credits_no_event(self) -> None:
        wait = results.TABLE["groups_waits_memory"].advice
        event = {"__typename": "LogMessageEvent", "runId": "run", "message": wait}
        data = {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": [event]}}
        self.assertTrue(whole_reply.same_event(json.dumps({"data": data}), event))
        self.assertFalse(whole_reply.same_event({"data": data}, event), "an answer is the text that the server sent, not a parsed copy")
        union = {"logsForRun": {"__typename": "PythonError", "events": [event]}}
        incomplete = {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": [event, {"__typename": "LogMessageEvent", "runId": "run"}]}}
        unsaid = {"logsForRun": {"__typename": "EventConnection", "events": [event]}}
        for label, answer in (
            ("a list of errors", {"data": data, "errors": [{"message": "synthetic incomplete result"}]}),
            ("an empty list of errors", {"data": data, "errors": []}),
            ("a null errors member", {"data": data, "errors": None}),
            ("a member that the query does not ask for", {"data": data, "extensions": {}}),
            ("no data", {"errors": [{"message": "synthetic"}]}),
            ("data that is null", {"data": None}),
            ("an error beside the data of the logs", {"data": {"logsForRun": {**data["logsForRun"], "errors": []}}}),
            ("the events of an error union", {"data": union}),
            ("a log event with no message", {"data": incomplete}),
            ("a page that more events follow", {"data": {"logsForRun": {**data["logsForRun"], "hasMore": True}}}),
            ("a page that does not say whether more events follow", {"data": unsaid}),
        ):
            with self.subTest(label):
                self.assertFalse(whole_reply.same_event(json.dumps(answer), event))
        repeated = '{"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": false, "events": []}}, "data": ' + json.dumps(data) + "}"
        self.assertFalse(whole_reply.same_event(repeated, event))


class JobRows(unittest.TestCase):
    """Bronze, the group start, the raw copy, Gold, retention and the catalog proof."""

    def test_the_decoder_refusal(self) -> None:
        runner: Any = import_runner("bronze_decode")
        expected = "bronze_decode_refused_case_file_gzip_incomplete"
        status = results.TABLE[expected].status
        self.assertTrue(runner.job_refused("", line(expected), status, expected))
        self.assertFalse(runner.job_refused("", line(expected), 0, expected), "a row of the status 1 beside the exit status 0 is no refusal")
        self.assertFalse(runner.job_refused("a product that was not held\n", line(expected), status, expected))
        for label, reply in beside(expected, "bronze_decode_refused_case_file_cut_short"):
            with self.subTest(label):
                self.assertFalse(runner.job_refused("", reply, status, expected))

    def test_the_group_start(self) -> None:
        runner: Any = import_runner("stack_groups")
        self.assertTrue(runner.up_reply(runner.Streams("", line("groups_up_nothing_to_start")), 0, started=False))
        self.assertFalse(
            runner.up_reply(runner.Streams("", line("groups_up_nothing_to_start")), 1, started=False), "a row of the status 0 beside the exit status 1"
        )
        for label, reply in beside("groups_up_nothing_to_start", "groups_up_started"):
            with self.subTest(label):
                self.assertFalse(runner.up_reply(runner.Streams("", reply), 0, started=False))
        scaled, unconfirmed = line("groups_scaled_from_zero_airbyte_server"), line("groups_scale_not_confirmed_airbyte_server")
        for label, reply, started, holds in (
            ("a start that names what it scaled", scaled + line("groups_up_started"), True, True),
            ("a start of services alone", line("groups_up_started"), True, True),
            ("a scaled workload beside nothing to start", scaled + line("groups_up_nothing_to_start"), False, False),
            ("a workload named twice", scaled + scaled + line("groups_up_started"), True, False),
            ("a workload in both families", scaled + unconfirmed + line("groups_up_started"), True, False),
            ("a workload that was not confirmed", unconfirmed + line("groups_up_started"), True, False),
        ):
            with self.subTest(label):
                self.assertEqual(holds, runner.up_reply(runner.Streams("", reply), 0, started=started))

    def test_the_raw_copy(self) -> None:
        runner: Any = import_runner("ingestion_host")
        host = mock.Mock(bucket="synthetic_bucket")
        finished = line(runner.FINISHED_CODE)
        host.in_code.return_value = (0, '{"job": 31001}\n', finished)
        self.assertEqual((0, {"job": 31001}, "ok"), runner.Host._raw_copy_call(host, ("start", "--run", "ab1234cd"), stdin=None, timeout=5.0, mark=None))
        for label, reply in beside(runner.FINISHED_CODE, "notice_not_passed"):
            with self.subTest(label):
                host.in_code.return_value = (0, '{"job": 31001}\n', reply)
                self.assertEqual(
                    (0, {}, "unreadable_reply"), runner.Host._raw_copy_call(host, ("start", "--run", "ab1234cd"), stdin=None, timeout=5.0, mark=None)
                )

    def gold_refusal(self, stderr: str) -> bool:
        fixture = gold_sealed.Refusals()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        stack = fixture.stack([(1, "", stderr)])
        record = gold_sealed.gold_record()
        run = fixture.module.GoldRun.__new__(fixture.module.GoldRun)
        run.registry, run.labels, run.taken = gold_sealed.run_registry_stand_in(), {}, set()
        run.record, run.gold, run.trunk = record, stack, "trunk"
        run.stack = SimpleNamespace(spark_containers=lambda: [])
        run.head = lambda _branch: "synthetic_head"
        run.name = lambda base: base
        run.refused_from("synthetic empty source", "built", "source", fixture.module.PLANTED_LAB_CODES)
        return bool(record.observations[0].passed)

    def test_the_gold_refusal(self) -> None:
        self.assertTrue(self.gold_refusal(line("gold_dimensions_empty_source")))
        for label, reply in beside("gold_dimensions_empty_source", "gold_dimensions_key_null"):
            with self.subTest(label):
                self.assertFalse(self.gold_refusal(reply))
        with self.subTest("a row of another command"):
            self.assertFalse(self.gold_refusal(line("unexpected_error") + line("gold_dimensions_empty_source")))

    def test_the_retention_refusals(self) -> None:
        cases = refusal_checks.MaintenanceRefusals()
        real = cases.real()
        self.assertTrue(all(cases.drive(real)[label] for label in cases.CASES))
        changed = {
            "no line break": [(code, out, (streams[0], streams[1].removesuffix("\n"))) for code, out, streams in real],
            "a terminal row before": [(code, out, (streams[0], line("unexpected_error") + streams[1])) for code, out, streams in real],
            "a line after the row": [(code, out, (streams[0], streams[1] + "Traceback\n")) for code, out, streams in real],
        }
        for label, outputs in changed.items():
            found = cases.drive(outputs)
            for case in cases.CASES:
                with self.subTest(label, case=case):
                    self.assertFalse(found[case])

    def second_job(self, stderr: str) -> bool:
        runner: Any = import_runner("catalog_proof")
        run = mock.MagicMock()
        run.stack.job.return_value = (1, "", stderr, 0.1)
        run.nessie.reference.return_value = SimpleNamespace(hash="a" * 64)
        runner.Proof.second_job(run, "synthetic_branch", {"branch_hash": "a" * 64})
        return bool(run.record.check.call_args.args[3])

    def test_the_second_catalog_proof_job(self) -> None:
        runner: Any = import_runner("catalog_proof")
        self.assertTrue(self.second_job(line(runner.CONFLICT_ROW)))
        for label, reply in beside(runner.CONFLICT_ROW):
            with self.subTest(label):
                self.assertFalse(self.second_job(reply))

    def catalog_case(self, method: str, replies: list[tuple[int, str]], *arguments: str) -> dict[str, bool]:
        """The verdicts of one method of the catalog proof, whose jobs answer with ``replies``, each an exit status and an error stream."""
        runner: Any = import_runner("catalog_proof")
        run = mock.MagicMock()
        # What the runner's one reader proves of each reply (``job_answer``), as its ``launch`` and ``run_job`` give it.
        answers = [(code, runner.job_answer(code, "", err, "synthetic_branch", 3), 1.0) for code, err in replies]
        run.launch.side_effect, run.run_job.side_effect = list(answers), list(answers)
        run.stack.spark_containers.return_value = []
        run.stack.target.run.return_value = (0, "MEM_LIMIT_SYNTHETIC=1000m\n", "")
        run.nessie.reference.return_value = SimpleNamespace(hash="a" * 64)
        run.entries.return_value = [runner.TABLE]
        getattr(runner.Proof, method)(run, *arguments)
        return {call.args[0]: bool(call.args[3]) for call in run.record.check.call_args_list}

    def test_the_catalog_job_that_cannot_reach_nessie_and_the_one_past_its_deadline(self) -> None:
        refused, late = (1, line("catalog_proof_catalog_error")), (124, line("catalog_proof_timeout"))
        self.assertEqual([True, True], list(self.catalog_case("bounded_failures", [refused, late]).values()))
        self.assertTrue(self.catalog_case("bounded_failures", [refused, (124, line(CREATED) + late[1])])["a job past its deadline"])
        for label, reply in beside("catalog_proof_catalog_error"):
            with self.subTest("no route", reply=label):
                self.assertFalse(self.catalog_case("bounded_failures", [(1, reply), late])["no route to Nessie"])
        for label, reply in beside("catalog_proof_timeout"):
            with self.subTest("deadline", reply=label):
                self.assertFalse(self.catalog_case("bounded_failures", [refused, (124, reply)])["a job past its deadline"])

    def test_the_catalog_job_that_fails_after_its_write(self) -> None:
        expected = "planned_failure_after_the_write"
        case = "a job that fails after its write"
        self.assertTrue(self.catalog_case("failed_job", [(1, line(CREATED) + line(expected))])[case])
        for label, reply in beside(expected):
            with self.subTest(label):
                self.assertFalse(self.catalog_case("failed_job", [(1, line(CREATED) + reply)])[case])
        with self.subTest("the words of the failure and no row of it"):
            self.assertFalse(self.catalog_case("failed_job", [(1, "a planned failure\n")])[case])

    def test_the_catalog_job_with_too_small_a_limit(self) -> None:
        runner: Any = import_runner("catalog_proof")
        expected = "catalog_proof_memory_limit"
        passed = self.catalog_case("too_small_limit", [(2, line(CREATED) + line(expected))], "limits.env")
        self.assertTrue(passed[runner.SMALL_LIMIT_CASE])
        for label, reply in (("no row that it made its branch", line(expected)), *((name, line(CREATED) + text) for name, text in beside(expected))):
            with self.subTest(label):
                self.assertFalse(self.catalog_case("too_small_limit", [(2, reply)], "limits.env")[runner.SMALL_LIMIT_CASE])


class ReplayResults(unittest.TestCase):
    """The kept result of a replay request."""

    def setUp(self) -> None:
        self.scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def joined_gate(self, kept: str) -> bool:
        joined: Any = import_runner("stack_joined")
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        run = mock.Mock()
        run.replay_run = run.scratch = scratch
        run.health.return_value = "running/healthy"
        run.sent_since.return_value = 8
        run.compose_run.return_value = (0, "replay_control.json\n", "")
        run.replay_command.side_effect = [
            (0, "", ""),
            (0, "", ""),
            (0, "", line("replay_submit_queued")),
            (0, json.dumps({"events": 8, "occurrences": 2, "schedule_sha256": "d" * 64}) + "\n", ""),
            (0, "", line("replay_submit_unchanged")),
            (0, "", line("replay_submit_queued")),
        ]
        finished = json.dumps({"request": "replay_control", "outcome": "finished", "exit_code": 0, "error": ""}) + "\n"
        run.replay_file.side_effect = ["", finished, "", kept]
        target, substitute = scratch / "before.vital", scratch / "substitute.vital"
        target.write_bytes(b"synthetic object data")
        store = mock.Mock()
        store.list_versions.return_value = [SimpleNamespace(key="landing/vital_files/0908.vital")]
        store.path_of.side_effect = [target, substitute]
        with (
            mock.patch.object(joined, "make_run_id", side_effect=["replay_control", "replay_synthetic"]),
            mock.patch.object(joined.time, "sleep"),
        ):
            joined.replay_cases(run, store)
        return bool(next(call.args[3] for call in run.record.check.call_args_list if call.args[0] == "replay service: a substituted version (planted)"))

    def test_the_joined_gate_takes_one_key_each_a_whole_status_and_the_gate_s_code(self) -> None:
        body = '{"request":"replay_synthetic","outcome":"failed","exit_code":3,"error":"replay_gate_version_substituted"}\n'
        self.assertTrue(self.joined_gate(body))
        for label, kept in (
            ("a status that is not a whole number", body.replace('"exit_code":3', '"exit_code":3.0')),
            ("a repeated error key", body.replace('"error":', '"error":"replay_gate_missing","error":')),
            ("a repeated status key", body.replace('"exit_code":3', '"exit_code":2,"exit_code":3')),
            ("another status", body.replace('"exit_code":3', '"exit_code":2')),
            ("another cause", body.replace("replay_gate_version_substituted", "replay_gate_missing")),
            ("no JSON", "synthetic\n"),
        ):
            with self.subTest(label):
                self.assertFalse(self.joined_gate(kept))

    def test_a_failed_request_is_credited_only_with_the_code_of_its_case(self) -> None:
        replay: Any = import_runner("stack_replay")
        kept = {"request": "replay_synthetic", "outcome": "failed", "exit_code": 2, "error": "replay_reference_not_text"}
        self.assertTrue(replay.failed_result(kept, "replay_synthetic", "replay_reference_not_text"))
        for label, other in (
            ("a success code", {**kept, "error": "exited_0"}),
            ("another cause", {**kept, "error": "replay_record_not_text"}),
            ("a status that is not a whole number", {**kept, "exit_code": 2.0}),
        ):
            with self.subTest(label):
                self.assertFalse(replay.failed_result(other, "replay_synthetic", "replay_reference_not_text"))
        with self.assertRaises(TypeError):
            replay.failed_result(kept, "replay_synthetic")

    def test_each_planted_record_expects_the_code_that_the_service_s_own_check_keeps(self) -> None:
        replay: Any = import_runner("stack_replay")
        document = dict(RECORD)
        planted = replay.planted_records(lambda: dict(document))
        self.assertEqual(set(replay.PLANTED_REFUSALS), set(planted))
        for name, (text, referenced) in planted.items():
            with self.subTest(name):
                inbox = self.scratch / name.replace(" ", "_")
                inbox.mkdir()
                request = inbox / f"{document['run_id']}.json"
                request.write_text(text)
                if referenced:
                    serve.reference_of(request).write_text(REFERENCE)
                refused = serve.unusable(request)
                if refused is None:
                    self.fail("the service's check passed a planted record")
                kept = whole_reply.kept_record(serve.result_text(request, refused))
                self.assertTrue(replay.failed_result(kept, document["run_id"], replay.PLANTED_REFUSALS[name]), refused.error)


class SubmitRows(unittest.TestCase):
    """A new and a repeated submission end with their own rows, and the runners read them."""

    def test_the_submit_command_ends_with_the_row_of_what_it_did(self) -> None:
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        replay = program()
        reference = scratch / "reference"
        reference.write_text(REFERENCE)
        argv = ["submit", "--manifest-reference", str(reference), "--inbox", str(scratch / "inbox")]
        for row in ("replay_submit_queued", "replay_submit_unchanged"):
            stdout, stderr = io.StringIO(), io.StringIO()
            stdin = SimpleNamespace(buffer=io.BytesIO(json.dumps(RECORD).encode()))
            with mock.patch.object(sys, "stdin", stdin), contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                status = replay.main(argv)
            with self.subTest(row):
                self.assertEqual((0, "", line(row)), (status, stdout.getvalue(), stderr.getvalue()))


class ScanSeesDirectSources(unittest.TestCase):
    """The scan follows a source that is compared where it is called, not only after it is assigned to a name."""

    def test_a_direct_call_of_a_source_is_flagged(self) -> None:
        source = """
def case(run):
    a = same_text(run.kept_decision(), "x\\n")
    b = "x" in run.command("g")[2]
    c = same_reply(run.command("g")[2], ["x"])
    d = run.command("g")[0] == 0
    e = same_reply(run.replay_command("submit", "x")[1], ["submitted"])
    code, out, err = run.replay_command("submit")
    f = same_reply(out, ["submitted"])
    code, out, err = run.replay_command("manifest")
    g = same_reply(run.replay_command("manifest")[1], ["product"])
    h = same_text(done(run.command("g")).stderr, "x\\n")
    i = no_reply(run.command("g").stderr)
    j = same_reply(run.command("g").stderr, ["x"])
    k = kept_codes(run.kept_decision()) == ["x"]
"""
        replies: dict[str, tuple[int, ...] | None] = {"command": (1, 2), "kept_decision": None, "replay_command": (1, 2)}
        operator: dict[str, tuple[int, ...] | None] = {"command": (2,), "kept_decision": None, "replay_command": (2,), "replay_command:submit": (1, 2)}
        found = scan.operator_comparisons(source, replies, operator)
        self.assertEqual([3, 5, 7, 9, 12, 14], sorted({number for number, _ in found}))
        self.assertIn((4, "compare"), scan.part_comparisons(source, replies))
        self.assertNotIn(6, [number for number, _ in scan.part_comparisons(source, replies)])

    def test_the_scan_of_each_runner_flags_each_partial_read_of_its_own_sources(self) -> None:
        planted = {
            "stack_admission": 'def planted_probe(run):\n    return same_text(run.kept_decision(), "x\\n")\n',
            "stack_joined": 'def planted_probe(run):\n    code, out, err = run.replay_command("submit")\n    return same_reply(out, ["submitted"])\n',
            "stack_replay": 'def planted_probe(service):\n    return same_reply(service.submit("x").stdout, ["submitted"])\n',
            "stack_groups": 'def planted_probe(groups):\n    run_id, status, tags, events = groups.job("x")\n    return same_text(events, "x")\n',
        }
        for name, probe in planted.items():
            with self.subTest(runner=name):
                path = scan.runner_path(name)
                if not path.is_file():
                    self.skipTest(f"tests/e2e/{name}.py is not in this checkout")
                readers = scan.READERS.get(name, frozenset())
                found = scan.operator_comparisons(f"{path.read_text()}\n\n{probe}", scan.REPLY_SOURCES[name], scan.OPERATOR_SOURCES[name], readers)
                self.assertEqual(1, len(found), found)


class DagsterWait(unittest.TestCase):
    """The job that waits for memory in a code location that states too little of it: every answer correct first, then one fault at a time."""

    RESOURCE = {"wait_seconds": 10}
    LEFT_RUNNING = "surgical_risk/group/probe_group/left_running"
    UP = ("up", "--detach", "--wait", "--no-deps", "--force-recreate", "--wait-timeout")

    def case(self, **faults: Any) -> tuple[bool, dict[str, bool]]:
        """Run the case with the one answer of ``faults`` changed, check each step and its order, and give the verdict and its flags."""
        runner: Any = import_runner("stack_groups")
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (scratch / "host.env").write_text("STACK_TEST_KEPT=1\n")
        order: list[tuple[Any, ...]] = []
        location = faults.get("location", "synthetic location")

        def write(path: Path, text: str) -> None:
            order.append(("write", path, text))

        registry = gate_record()

        def recreate(held: Any, reader: Any, *arguments: Any) -> tuple[int, str]:
            *named, start = arguments
            # The reader of the recreate is the Docker step gate's own, of this run's registry (rule G2).
            self.assertIsInstance(reader, docker_gate.GateReader)
            self.assertIs(registry, reader.gate.registry)
            order.append(("recreate", held, *named))
            if faults.get("taken"):
                raise runner.admitted_launch.NameTaken("synthetic")
            return int(start()[0]), ""

        def compose_run(*words: str, timeout: float) -> tuple[int, str]:
            order.append(("compose", *words, timeout))
            return faults.get("code", 0), ""

        def wait_for(seconds: float, ready: Any) -> bool:
            order.append(("wait", seconds))
            return bool(ready())

        def job(services: list[str], group: str, *, resource: dict[str, Any]) -> tuple[str, str, dict[str, str], str]:
            order.append(("job", tuple(services), group, resource))
            engine = {"__typename": "EngineEvent", "runId": "synthetic_run", "message": "Executing steps in process (pid: 1)", "error": None}
            events = [
                engine,
                *(runner.log_event(faults.get("event_run", "synthetic_run"), message) for message in faults.get("messages", [runner.WAIT_LINE])),
                *faults.get("beside", []),
            ]
            reply = json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": events}}})
            return "synthetic_run", faults.get("status", "FAILURE"), faults.get("tags", {self.LEFT_RUNNING: "none"}), faults.get("reply", reply)

        worker = iter(("id exited start", faults.get("worker", "id exited start")))

        def marks(services: tuple[str, ...]) -> dict[str, str]:
            order.append(("marks", *services))
            return {service: str(next(worker)) for service in services}

        groups = mock.Mock(compose=scratch, project="synthetic_project", registry=registry, reader="synthetic reader", job=job)
        groups.inherited = inherited_workloads.Inherited("synthetic", frozenset())
        groups.stack.wait_for, groups.stack.compose_run, groups.stack.location = wait_for, compose_run, lambda: location
        groups.marks = marks
        with mock.patch.object(runner.data_cache, "write_text", write), mock.patch.object(runner.admitted_launch, "launch_recreate", recreate):
            runner.admission_in_job(groups)
        up = [("compose", *self.UP, "240", "dagster_code_location", 420)]
        self.assertEqual(
            [
                ("write", scratch / "host.env", "STACK_TEST_KEPT=1\nSTACK_TEST_AVAILABLE_MIB=4100\n"),
                ("recreate", registry, scratch / "recreate.yml", "synthetic_project", "dagster_code_location"),
                *([] if faults.get("taken") else up),
                ("wait", 240),
                ("marks", "probe_worker"),
                ("job", ("probe_worker",), "probe_group", self.RESOURCE),
                ("marks", "probe_worker"),
            ],
            order,
        )
        self.assertEqual(1 if faults.get("taken") else 0, groups.refused.call_count, "a name that is not free is in the record")
        groups.record.check.assert_called_once()
        call = groups.record.check.call_args
        self.assertEqual({"recreate exit code": 1 if faults.get("taken") else faults.get("code", 0)}, call.kwargs["exits"])
        return bool(call.args[3]), call.kwargs["flags"]

    def test_the_events_hold_no_figure_only_in_a_whole_answer(self) -> None:
        self.assertTrue(self.case()[1]["the events hold no figure"])
        self.assertFalse(self.case(reply="")[1]["the events hold no figure"], "an empty text is no answer")

    def test_the_verdict_needs_each_of_its_conditions(self) -> None:
        runner: Any = import_runner("stack_groups")
        passed, flags = self.case()
        self.assertTrue(passed)
        self.assertEqual({True}, set(flags.values()))
        figure = {"__typename": "LogMessageEvent", "runId": "synthetic_run", "message": "synthetic: 4100 MiB"}
        for fault, changed, false in (
            ("the recreate failed", {"code": 1}, set()),
            ("the name of the new container is not free", {"taken": True}, set()),
            ("the code location did not load", {"location": None}, {"the code location loaded"}),
            ("the run succeeded", {"status": "SUCCESS"}, {"the run failed"}),
            ("the wait's line came twice", {"messages": [runner.WAIT_LINE, runner.WAIT_LINE]}, {"the job failed with the fixed advice of a wait"}),
            ("another failure beside the wait", {"messages": [runner.WAIT_LINE, runner.NOT_HEALTHY_LINE]}, {"the job failed with the fixed advice of a wait"}),
            ("no line of a wait", {"messages": []}, {"the job failed with the fixed advice of a wait"}),
            ("the line of a wait of another run", {"event_run": "another_run"}, {"the job failed with the fixed advice of a wait"}),
            ("the worker runs", {"worker": "id running later"}, {"the service stays stopped"}),
            ("the worker was started and stopped", {"worker": "id exited later"}, {"the service stays stopped"}),
            ("the worker is another container", {"worker": "id2 exited start"}, {"the service stays stopped"}),
            ("the tags name the worker", {"tags": {self.LEFT_RUNNING: "probe_worker"}}, {"the tags say nothing is left"}),
            ("the tags are missing", {"tags": {}}, {"the tags say nothing is left"}),
            ("an event shows a figure", {"beside": [figure]}, {"the events hold no figure"}),
        ):
            with self.subTest(fault=fault):
                passed, flags = self.case(**changed)
                self.assertFalse(passed)
                self.assertEqual(false, {name for name, held in flags.items() if not held})


if __name__ == "__main__":
    unittest.main()
