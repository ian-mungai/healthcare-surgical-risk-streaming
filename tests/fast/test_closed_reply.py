"""A job's reply is taken only in its closed form, and a sealed runner never prints the message of an exception that nothing took.

Failure modes covered here:

- A reply with a key more, a key less, a value of another type or a key twice was read, so a count could cross from a job in a field nobody asked for.
- ``True`` was read as the whole number 1, ``1.0`` as a whole number, or a number that standard JSON does not have as a value.
- A job that printed two replies, or none, gave a reply.
- A refused reply left a part of itself in the record.
- An exception that nothing took, in the runner or in one of its threads, ended with a traceback that held its message.
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import threading
import unittest
from typing import Any

from tests.e2e.run_record import Record
from tests.fast import run_save
from tests.fast.closed_reply import NOTHING, Checked, Exactly, ListOf, Matching, OneOf, SomeOf, accepted_reply, fits, read_reply, row_schema

MARKER = "763846271"
SCHEMA: dict[str, object] = {"match": bool, "appended": Exactly(1), "kind": OneOf(("a", "b")), "rows": ListOf(row_schema((("n", "bigint"), ("v", "double"))))}
GOOD: dict[str, Any] = {"match": True, "appended": 1, "kind": "a", "rows": [{"n": 1, "v": 1.5}, {"n": None, "v": None}]}


def line(document: object, prefix: str = "RESULT ") -> str:
    return prefix + json.dumps(document) + "\n"


class ClosedForm(unittest.TestCase):
    def test_the_exact_form_is_read_and_lines_before_it_are_ignored(self) -> None:
        self.assertEqual(GOOD, read_reply("a warning\n" + line(GOOD), SCHEMA))

    def test_a_key_more_a_key_less_or_another_type_gives_no_reply(self) -> None:
        changes: dict[str, dict[str, Any]] = {
            "a key more": {**GOOD, "test_rows": int(MARKER)},
            "a key less": {name: value for name, value in GOOD.items() if name != "kind"},
            "a Boolean as a number": {**GOOD, "appended": True},
            "a whole number as a float": {**GOOD, "appended": 1.0},
            "a number as a Boolean": {**GOOD, "match": 1},
            "another text": {**GOOD, "kind": MARKER},
            "a row with a key more": {**GOOD, "rows": [{"n": 1, "v": 1.0, "held": 3}]},
            "a row with a text for a number": {**GOOD, "rows": [{"n": MARKER, "v": 1.0}]},
        }
        for label, changed in changes.items():
            with self.subTest(label):
                self.assertIsNone(read_reply(line(changed), SCHEMA))

    def test_a_key_twice_a_number_that_json_does_not_have_two_replies_or_none_give_no_reply(self) -> None:
        for label, output in {
            "a key twice": 'RESULT {"match": true, "match": false}\n',
            "not a number": 'RESULT {"match": NaN}\n',
            "two replies": line({"match": True}) + line({"match": True}),
            "no reply": "no line\n",
            "not an object": "RESULT [true]\n",
            "not JSON": "RESULT {\n",
        }.items():
            with self.subTest(label):
                self.assertIsNone(read_reply(output, {"match": bool}))

    def test_a_number_too_large_for_its_type_gives_no_reply(self) -> None:
        for label, number in (("a fraction", "1e999"), ("a negative fraction", "-1E+400"), ("a whole number", str(2**63)), ("below", str(-(2**63) - 1))):
            with self.subTest(label):
                self.assertIsNone(read_reply(f'RESULT {{"rows": {{"held": {number}}}}}\n', {"rows": Checked(lambda _: True)}))
        self.assertEqual({"n": 2**63 - 1, "v": 1e308}, read_reply(f'RESULT {{"n": {2**63 - 1}, "v": 1e308}}\n', {"n": int, "v": float}))

    def test_a_column_with_its_own_form_may_have_a_type_that_has_no_default(self) -> None:
        schema = row_schema((("written_at", "timestamp"), ("n", "bigint")), written_at=(NOTHING, str))
        self.assertTrue(fits(schema, {"written_at": "a time", "n": 1}))
        with self.assertRaises(KeyError):
            row_schema((("written_at", "timestamp"),))

    def test_the_other_forms(self) -> None:
        self.assertTrue(fits(Matching("[0-9a-f]{4}"), "ab12"))
        self.assertFalse(fits(Matching("[0-9a-f]{4}"), "ab123"))
        self.assertTrue(fits(SomeOf(("a", "b"), int), {"b": 2}))
        self.assertFalse(fits(SomeOf(("a", "b"), int), {"c": 2}))
        self.assertTrue(fits((NOTHING, str), None))
        self.assertFalse(fits(float, float("inf")))
        self.assertFalse(fits(Exactly([1]), [True]))

    def test_a_refused_reply_gives_no_reply_a_failing_exit_and_one_fixed_failure_that_holds_nothing_of_it(self) -> None:
        record = Record(feature="f", slug="s", rerun="r")
        self.assertEqual((1, {}), accepted_reply(record, 0, line({"match": True, "test_rows": int(MARKER)}), {"match": bool}))
        self.assertEqual([False], [item.passed for item in record.observations])
        self.assertNotIn(MARKER, json.dumps([vars(item) for item in record.observations]))

    def test_a_call_with_no_form_reads_no_line_of_the_output(self) -> None:
        record = Record(feature="f", slug="s", rerun="r")
        self.assertEqual((0, {}), accepted_reply(record, 0, line({"test_rows": int(MARKER)}), None))
        self.assertEqual([], record.observations)

    def test_a_job_that_failed_keeps_its_exit_code_and_gives_no_reply(self) -> None:
        record = Record(feature="f", slug="s", rerun="r")
        self.assertEqual((70, {}), accepted_reply(record, 70, line({"match": True}), {"match": bool}))
        self.assertEqual([], record.observations)


class WholeReplyLine(unittest.TestCase):
    """Fix round 7, rule S7: a reply line is whole only with its final newline; a line that the output cut is no reply, whatever it holds."""

    def test_a_reply_line_without_its_newline_is_no_reply(self) -> None:
        self.assertEqual({"rows": 3}, read_reply('RESULT {"rows": 3}\n', {"rows": int}))
        self.assertIsNone(read_reply('a line\nRESULT {"rows": 3}\nanother line', {"rows": int}))
        self.assertIsNone(read_reply('RESULT {"rows": 3}', {"rows": int}))
        self.assertIsNone(read_reply('a line\nRESULT {"rows": 3}', {"rows": int}))

    def test_any_text_after_the_complete_reply_makes_the_read_unproved(self) -> None:
        # Fix round 9, rule S8: one answer per read. A cut line, a bare RESULT, a repeated line or a trailing message after the reply gives no reply.
        reply = 'RESULT {"rows": 3}\n'
        self.assertEqual({"rows": 3}, read_reply("a warning\n" + reply, {"rows": int}))
        for tail in ("RESULT", "RESULT\n", "RESULT \n", reply, "done\n", "another line", "\n"):
            with self.subTest(tail=tail):
                self.assertIsNone(read_reply(reply + tail, {"rows": int}))
        self.assertIsNone(read_reply("RESULT\n" + reply, {"rows": int}))

    def test_the_other_replies_of_the_same_program_follow_only_as_declared(self) -> None:
        both = 'MOVED {"rows": 3}\nWRITTEN {"a": 1}\n'
        written = (("WRITTEN ", {"a": int}),)
        self.assertEqual({"rows": 3}, read_reply(both, {"rows": int}, "MOVED ", written))
        for output in (both + "done\n", both + "WRITTEN", 'MOVED {"rows": 3}\n', 'MOVED {"rows": 3}\nWRITTEN', 'MOVED {"rows": 3}\ndone\n'):
            with self.subTest(output=output):
                self.assertIsNone(read_reply(output, {"rows": int}, "MOVED ", written))
        self.assertIsNone(read_reply(both, {"rows": int}, "MOVED "))

    def test_a_declared_follow_on_line_is_read_in_its_own_closed_form(self) -> None:
        # Fix round 10 item 6, rule S8: a follow-on line that only starts with its prefix (malformed, of another form or a key twice) proves nothing, so
        # the reply before it gives nothing either.
        written = (("WRITTEN ", {"a": int}),)
        for tail in ("WRITTEN malformed\n", 'WRITTEN {"a": "1"}\n', 'WRITTEN {"a": 1, "b": 2}\n', 'WRITTEN {"a": 1, "a": 1}\n', "WRITTEN \n"):
            with self.subTest(tail=tail):
                self.assertIsNone(read_reply('MOVED {"rows": 3}\n' + tail, {"rows": int}, "MOVED ", written))


class SealedExit(unittest.TestCase):
    def setUp(self) -> None:
        self.addCleanup(setattr, sys, "excepthook", sys.excepthook)
        self.addCleanup(setattr, threading, "excepthook", threading.excepthook)

    def test_an_exception_that_nothing_took_ends_with_its_class_only(self) -> None:
        def main() -> int:
            try:
                raise KeyError(MARKER)
            except KeyError as inner:
                raise RuntimeError(f"held-out count {MARKER}") from inner

        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            self.assertEqual(1, run_save.sealed_exit(main))
        self.assertNotIn(MARKER, errors.getvalue())
        self.assertIn("RuntimeError", errors.getvalue())

    def test_an_exit_with_a_text_and_an_interrupt_print_no_message(self) -> None:
        def leaves() -> int:
            raise SystemExit(f"held-out count {MARKER}")

        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            self.assertEqual(1, run_save.sealed_exit(leaves))
        self.assertNotIn(MARKER, errors.getvalue())

        def interrupted() -> int:
            try:
                raise ValueError(MARKER)
            except ValueError:
                raise KeyboardInterrupt from sys.exception()

        with self.assertRaises(KeyboardInterrupt) as caught:
            run_save.sealed_exit(interrupted)
        self.assertTrue(caught.exception.__suppress_context__)

    def test_an_exit_code_of_the_runner_is_kept(self) -> None:
        def two() -> int:
            raise SystemExit(2)

        self.assertEqual(2, run_save.sealed_exit(two))
        self.assertEqual(0, run_save.sealed_exit(lambda: 0))

    def test_a_thread_that_fails_prints_its_class_only(self) -> None:
        def fail() -> None:
            raise ValueError(f"held-out count {MARKER}")

        def main() -> int:
            worker = threading.Thread(target=fail)
            worker.start()
            worker.join(timeout=30)
            return 0

        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            run_save.sealed_exit(main)
        self.assertNotIn(MARKER, errors.getvalue())
        self.assertIn("ValueError", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
