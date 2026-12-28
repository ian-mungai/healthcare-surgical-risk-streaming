"""Rule E9 (lead, Dec 9 2026): the one module that judges a process's reply and a GraphQL answer (``scripts/reply_reader.py``). Each case is a reply that an
earlier reader of rule E8 credited, or an edge of the two grammars. Synthetic values only."""

from __future__ import annotations

import json
import unittest
from typing import Any

from scripts import results
from scripts.reply_reader import Answer, Invalid, NoAnswer, Other, Pass, Refused, Text, graphql_reply, process_reply

SUCCESS = results.line("exited_0")
REFUSAL = results.line("spark_launcher_wrong_workload")
FAILED = results.line("exited_1")
STARTED = results.line("groups_up_started")
FAILED_CHECK = results.line("check_failed_row_count")
KEPT_WARNING = results.line("groups_record_written")
PRODUCT = "synthetic product\n"


def generic(status: int) -> str:
    return results.BY_STATUS.get(status, results.UNLISTED)


class ProcessReply(unittest.TestCase):
    def test_a_whole_terminal_row_of_the_exit_status_is_a_pass_with_its_product_or_a_refusal(self) -> None:
        self.assertEqual(Pass(PRODUCT, "exited_0"), process_reply(PRODUCT.encode(), SUCCESS.encode(), 0))
        self.assertEqual(Pass("", "groups_up_started"), process_reply(b"", STARTED.encode(), 0))
        self.assertEqual(Refused("spark_launcher_wrong_workload"), process_reply(b"", REFUSAL.encode(), results.TABLE["spark_launcher_wrong_workload"].status))

    def test_text_is_read_as_its_bytes(self) -> None:
        self.assertEqual(process_reply(PRODUCT.encode(), SUCCESS.encode(), 0), process_reply(PRODUCT, SUCCESS, 0))

    def test_a_warning_before_the_terminal_row_stays_once_in_order(self) -> None:
        kept = process_reply(b"", (KEPT_WARNING + KEPT_WARNING + SUCCESS).encode(), 0)
        self.assertEqual(Pass("", "exited_0", ("groups_record_written",)), kept)

    def test_a_warning_that_marks_a_failed_check_makes_the_reply_no_pass(self) -> None:
        self.assertEqual(Invalid(0), process_reply(PRODUCT.encode(), (FAILED_CHECK + SUCCESS).encode(), 0))
        self.assertEqual(Refused("exited_1", ("check_failed_row_count",)), process_reply(b"", (FAILED_CHECK + FAILED).encode(), 1))

    def test_a_refusal_and_a_success_row_in_either_order_are_invalid(self) -> None:
        for order in (REFUSAL + SUCCESS, SUCCESS + REFUSAL, SUCCESS + SUCCESS, REFUSAL + REFUSAL):
            for status in (0, 1, 2):
                with self.subTest(order=order, status=status):
                    self.assertEqual(Invalid(status), process_reply(PRODUCT.encode(), order.encode(), status))

    def test_a_cut_line_anywhere_is_invalid(self) -> None:
        cut = SUCCESS.removesuffix("\n")
        for text in (cut, SUCCESS + cut, KEPT_WARNING + cut, REFUSAL + cut, cut + "\n" + cut, "x" + SUCCESS):
            with self.subTest(text=text):
                self.assertEqual(Invalid(0), process_reply(b"", text.encode(), 0))

    def test_no_row_a_foreign_line_or_a_traceback_is_invalid_and_keeps_the_status(self) -> None:
        trace = "Traceback (most recent call last):\n  File synthetic\nValueError: synthetic\n"
        for text in ("", "\n", "progress\n", trace + SUCCESS, SUCCESS + trace, KEPT_WARNING, f" {SUCCESS}", SUCCESS + "\n"):
            for status in (0, 1, 3, 137):
                with self.subTest(text=text, status=status):
                    self.assertEqual(Invalid(status), process_reply(PRODUCT.encode(), text.encode(), status))

    def test_the_row_status_is_the_exit_status(self) -> None:
        self.assertEqual(Invalid(2), process_reply(b"", SUCCESS.encode(), 2))
        self.assertEqual(Invalid(0), process_reply(b"", FAILED.encode(), 0))
        self.assertEqual(Invalid(2), process_reply(b"", FAILED.encode(), 2))

    def test_a_killed_process_is_invalid_beside_any_stderr(self) -> None:
        for text in (SUCCESS, FAILED, REFUSAL, ""):
            for status in (-9, -15, -1):
                with self.subTest(text=text, status=status):
                    self.assertEqual(Invalid(status), process_reply(b"", text.encode(), status))

    def test_stdout_is_released_only_with_a_pass(self) -> None:
        self.assertEqual(Invalid(1), process_reply(PRODUCT.encode(), FAILED.encode(), 1))
        self.assertEqual(Invalid(1), process_reply(PRODUCT.encode(), REFUSAL.encode(), 1))
        self.assertEqual(Pass(PRODUCT, "exited_0"), process_reply(PRODUCT.encode(), SUCCESS.encode(), 0))

    def test_bytes_that_are_not_text_are_invalid(self) -> None:
        self.assertEqual(Invalid(0), process_reply(b"\xff\xfe", SUCCESS.encode(), 0))
        self.assertEqual(Invalid(0), process_reply(b"", b"\xff" + SUCCESS.encode(), 0))

    def test_the_status_must_be_a_whole_number(self) -> None:
        for status in (True, None, 0.0, "0"):
            with self.subTest(status=status):
                self.assertIsInstance(process_reply(b"", SUCCESS.encode(), status), Invalid)  # type: ignore[arg-type]

    def test_the_row_of_an_invalid_reply_is_the_invalid_row_at_every_status(self) -> None:
        for status in (0, 1, 2, 124, 137, -9, 99):
            with self.subTest(status=status):
                self.assertEqual(results.INVALID, Invalid(status).row)

    def test_the_product_gives_its_whole_lines_only(self) -> None:
        self.assertEqual(("RESULT {}", "next"), Pass("RESULT {}\nnext\n", "exited_0").whole_lines())
        self.assertEqual((), Pass("", "exited_0").whole_lines())
        self.assertIsNone(Pass("RESULT {}", "exited_0").whole_lines())
        self.assertIsNone(Pass("RESULT {}\nRESULT {", "exited_0").whole_lines())


EVENT = {"__typename": "LogMessageEvent", "message": str}
SHAPE = {"logsForRun": {"__typename": "EventConnection", "events": [EVENT]}}


def document(data: object, **extra: Any) -> bytes:
    return json.dumps({"data": data, **extra}).encode()


class GraphqlReply(unittest.TestCase):
    def test_a_whole_answer_of_the_expected_shape_gives_its_data(self) -> None:
        data = {"logsForRun": {"__typename": "EventConnection", "events": [{"__typename": "LogMessageEvent", "message": "synthetic"}]}}
        self.assertEqual(Answer(data), graphql_reply(document(data), SHAPE))
        empty = {"logsForRun": {"__typename": "EventConnection", "events": []}}
        self.assertEqual(Answer(empty), graphql_reply(document(empty), SHAPE))

    def test_an_errors_member_at_any_level_is_no_answer(self) -> None:
        data = {"logsForRun": {"__typename": "EventConnection", "events": []}}
        self.assertEqual(NoAnswer(), graphql_reply(document(data, errors=[]), SHAPE))
        self.assertEqual(NoAnswer(), graphql_reply(document(data, errors=[{"message": "synthetic"}]), SHAPE))
        nested = {"logsForRun": {"__typename": "EventConnection", "events": [], "errors": []}}
        self.assertEqual(NoAnswer(), graphql_reply(document(nested), SHAPE))
        self.assertEqual(NoAnswer(), graphql_reply(b'{"errors":[{"message":"synthetic"}],"data":null}', SHAPE))

    def test_a_union_member_other_than_the_expected_one_is_no_answer(self) -> None:
        wrong = {"logsForRun": {"__typename": "PythonError", "events": []}}
        self.assertEqual(NoAnswer(), graphql_reply(document(wrong), SHAPE))
        launch = {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": str}}}
        error = {"launchRun": {"__typename": "PythonError", "run": {"runId": "synthetic_run"}}}
        self.assertEqual(NoAnswer(), graphql_reply(document(error), launch))

    def test_an_event_that_is_not_complete_is_no_answer(self) -> None:
        for event in (
            {"__typename": "LogMessageEvent"},
            {"message": "synthetic"},
            {"__typename": "LogMessageEvent", "message": None},
            {"__typename": "LogMessageEvent", "message": 3},
        ):
            with self.subTest(event=event):
                data = {"logsForRun": {"__typename": "EventConnection", "events": [event]}}
                self.assertEqual(NoAnswer(), graphql_reply(document(data), SHAPE))

    def test_an_extra_or_a_missing_key_at_any_level_is_no_answer(self) -> None:
        extra = {"logsForRun": {"__typename": "EventConnection", "events": [], "more": 1}}
        self.assertEqual(NoAnswer(), graphql_reply(document(extra), SHAPE))
        self.assertEqual(NoAnswer(), graphql_reply(document({}), SHAPE))
        self.assertEqual(NoAnswer(), graphql_reply(document({"logsForRun": {"__typename": "EventConnection"}}), SHAPE))
        self.assertEqual(NoAnswer(), graphql_reply(b'{"data":{"logsForRun":{"__typename":"EventConnection","events":[]}},"extensions":{}}', SHAPE))

    def test_a_key_given_twice_at_any_depth_is_no_answer(self) -> None:
        launch = {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": str}}}
        twice = '{"data":{"launchRun":{"__typename":"PythonError"}},"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"runId":"synthetic_run"}}}}'
        self.assertEqual(NoAnswer(), graphql_reply(twice.encode(), launch))
        deep = '{"data":{"launchRun":{"__typename":"LaunchRunSuccess","run":{"runId":"a","runId":"b"}}}}'
        self.assertEqual(NoAnswer(), graphql_reply(deep.encode(), launch))

    def test_a_value_of_another_type_is_no_answer_and_a_number_is_no_text(self) -> None:
        status = {"runOrError": {"__typename": "Run", "status": str, "ended": bool}}
        self.assertEqual(
            Answer({"runOrError": {"__typename": "Run", "status": "SUCCESS", "ended": True}}),
            graphql_reply(document({"runOrError": {"__typename": "Run", "status": "SUCCESS", "ended": True}}), status),
        )
        self.assertEqual(NoAnswer(), graphql_reply(document({"runOrError": {"__typename": "Run", "status": "SUCCESS", "ended": 1}}), status))
        self.assertEqual(NoAnswer(), graphql_reply(document({"runOrError": {"__typename": "Run", "status": 1, "ended": True}}), status))

    def test_alternatives_each_hold_their_own_whole_shape(self) -> None:
        other = {"__typename": ("RunStartEvent", "RunSuccessEvent"), "message": str}
        events = {"logsForRun": {"__typename": "EventConnection", "events": [(EVENT, other)]}}
        good = {
            "logsForRun": {
                "__typename": "EventConnection",
                "events": [{"__typename": "RunStartEvent", "message": "x"}, {"__typename": "LogMessageEvent", "message": "y"}],
            }
        }
        self.assertEqual(Answer(good), graphql_reply(document(good), events))
        bad = {"logsForRun": {"__typename": "EventConnection", "events": [{"__typename": "RunStartEvent"}]}}
        self.assertEqual(NoAnswer(), graphql_reply(document(bad), events))

    def test_other_is_any_text_but_its_names_so_an_event_with_no_fields_never_passes_for_one_that_has_them(self) -> None:
        check = {"__typename": "AssetCheckEvaluationEvent", "evaluation": {"checkName": str, "success": bool}}
        shape = {"logsForRun": {"__typename": "EventConnection", "events": [(check, {"__typename": Other(("AssetCheckEvaluationEvent",))})]}}
        good = {
            "logsForRun": {
                "__typename": "EventConnection",
                "events": [{"__typename": "RunStartEvent"}, {"__typename": "AssetCheckEvaluationEvent", "evaluation": {"checkName": "x", "success": True}}],
            }
        }
        self.assertEqual(Answer(good), graphql_reply(document(good), shape))
        bare = {"logsForRun": {"__typename": "EventConnection", "events": [{"__typename": "AssetCheckEvaluationEvent"}]}}
        self.assertEqual(NoAnswer(), graphql_reply(document(bare), shape))

    def test_text_that_is_not_one_json_object_is_no_answer(self) -> None:
        for text in (b"", b"[]", b"null", b"{", b'{"data":{}} {"data":{}}', b'{"data":NaN}', b"\xff", b'{"data": {"x": Infinity}}'):
            with self.subTest(text=text):
                self.assertEqual(NoAnswer(), graphql_reply(text, {}))
        self.assertEqual(Answer({}), graphql_reply(b'{"data":{}}', {}))
        self.assertEqual(Answer({}), graphql_reply('{"data":{}}', {}))


class TextShape(unittest.TestCase):
    def test_text_is_a_text_that_is_not_empty(self) -> None:
        self.assertEqual(Answer({"id": "x"}), graphql_reply('{"data":{"id":"x"}}', {"id": Text()}))
        for value in ('""', "null", "7", "true"):
            with self.subTest(value=value):
                self.assertEqual(NoAnswer(), graphql_reply('{"data":{"id":' + value + "}}", {"id": Text()}))


class NamedValues(unittest.TestCase):
    """``named`` gives what any answer names, whole or not, with every repeat of a key kept: the doubt of a gate that must see an ID that an answer refused."""

    def test_every_value_of_a_key_at_any_depth_is_named_also_in_an_answer_that_is_no_answer(self) -> None:
        text = '{"errors":[],"data":{"a":{"runId":"x","runId":"y"},"b":[{"runId":7},{"runId":""}]}}'
        found = graphql_reply(text, {})
        self.assertIsInstance(found, NoAnswer)
        self.assertEqual({"x", "y", 7, ""}, set(found.named("runId")))
        self.assertEqual({"x"}, set(NoAnswer('not json at all "runId": "x" and more').named("runId")))
        self.assertEqual({None}, set(NoAnswer('"runId": nonsense').named("runId")))

    def test_the_state_ids_of_a_scope_leave_out_the_entries_of_another_name(self) -> None:
        text = (
            '{"data":{"s":[{"name":"mine","scheduleState":{"id":"one"}},{"name":"other","scheduleState":{"id":"two"}},'
            '{"scheduleState":{"id":"three"}},{"name":"mine","scheduleState":{"status":"X"}}]}}'
        )
        found = graphql_reply(text, {})
        self.assertEqual(["None", "one", "three"], sorted(str(item) for item in found.named("id", parent="scheduleState", scope="mine")))
        whole = graphql_reply('{"data":{"x":{"id":"y"}}}', {"x": {"id": str}})
        self.assertEqual(Answer({"x": {"id": "y"}}), whole)
        self.assertEqual({"y"}, set(whole.named("id")))

    def test_text_that_is_not_json_names_nothing_under_a_parent(self) -> None:
        self.assertEqual((), NoAnswer("not json").named("id", parent="scheduleState"))


if __name__ == "__main__":
    unittest.main()
