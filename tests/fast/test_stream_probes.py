"""The probes that print the rows of a stream run's lake and topics check, before any output, that every row names only a case that the run admitted.

A probe runs in a job's container, so what it prints leaves the job. The runners that start it check its reply again, which is too late for a row of another
case. The probes are Git-ignored, so each case skips a probe that is not here. Each one runs here with its readers stood in: no Spark, Kafka or registry.

Failure modes covered here:

- A probe of the lake, of the ready topic or of the occurrence bounds exited 0 and printed a row of a case outside the admitted set.
- The bounds probe counted a message into a bound before the check of its case ID, so a message with an admitted occurrence and another case ID counted.
- A raw row or message of another case reached a later step before its check: an aggregation, whose error can name a value, or a lookup, whose failure left the
  rows already read out of the check.
- A table of the lake that could not be read was printed as a table that is not there, so "no feature error" and "no late or repeated decision" passed.
- A catalog reply that is not true or false was taken as an answer, so an unanswered read reported a table as not there.
- A stop of the session that failed, or any other error, ended a probe with a traceback that can hold the first error and so values of a row.
- A message or a row of an admitted occurrence with no case ID was printed or counted, where its schema has a case ID.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sys
import types
import unittest
from collections.abc import Mapping
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.formats import FORMATS, schema_of
from spark.streaming import rows as stream_rows

FOLDER = Path(__file__).resolve().parents[1] / "e2e" / "stream_stack"
ADMITTED = "908,9101"
HELD_OUT = "565"
# A value that stands for a row's contents, built while the test runs so that no constant of a source holds it.
MARKER = "".join(("763846", "271"))
REGISTRY = "http://registry:8080/apis/registry/v3"
TABLES = ("lake.feature.stream_features", "lake.stream.event_decisions", "lake.stream.occurrence_ledger", "lake.stream.feature_errors")


def lake_row(table: str, occurrence: str, case: int | None) -> dict[str, Any]:
    row: dict[str, Any] = {"run_id": MARKER, "occurrence_id": occurrence}
    if table == TABLES[0]:
        row |= {"case_id": case, "row_json": json.dumps({"features": {"solar8000_hr__min": 60.0}})}
    elif case is not None:
        row["case_id"] = case
    return row


class Table:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def orderBy(self, _: str) -> Table:
        return self

    def collect(self) -> list[Any]:
        return [SimpleNamespace(asDict=lambda row=row: dict(row), __getitem__=row.__getitem__) for row in self.rows]


class Snapshots(Table):
    def collect(self) -> list[Any]:
        return [{"snapshot_id": int(MARKER)}]


class LostSnapshots(Table):
    """A snapshot table that cannot be read."""

    def collect(self) -> list[Any]:
        raise RuntimeError("stand-in: the snapshot table cannot be read")


class LostRows(Table):
    """A table whose rows cannot be read."""

    def collect(self) -> list[Any]:
        raise RuntimeError(f"stand-in: the rows cannot be read {MARKER}")


def lake_session(
    rows: Mapping[str, list[dict[str, Any]]],
    lost: str = "",
    looked_up: list[str] | None = None,
    *,
    absent: str = "",
    unread: str = "",
    unanswered: str = "",
    stop_fails: bool = False,
    replies: Mapping[str, object] | None = None,
    stop_raises: type[BaseException] | None = None,
) -> ModuleType:
    """A stand-in for ``spark.session``: each table gives its rows and one snapshot. The snapshots of the table ``lost`` cannot be read, nor the rows of the
    table ``unread``; the catalog says that the table ``absent`` does not exist and gives no answer about the table ``unanswered``. ``looked_up`` notes each
    table that the probe asks for the rows or the snapshots of. With ``stop_fails`` the stop of the session raises, and ``replies`` gives what the catalog
    replies about a table in the place of true or false."""
    module = types.ModuleType("spark.session")

    def table(name: str) -> Table:
        if looked_up is not None:
            looked_up.append(name)
        if name.removesuffix(".snapshots") == absent:
            raise RuntimeError(f"stand-in: no such table {MARKER}")
        if not name.endswith(".snapshots"):
            return LostRows([]) if name == unread else Table(rows.get(name, []))
        return LostSnapshots([]) if name == f"{lost}.snapshots" else Snapshots([])

    def exists(name: str) -> object:
        if name == unanswered:
            raise RuntimeError(f"stand-in: the catalog gave no answer {MARKER}")
        return replies[name] if replies and name in replies else name != absent

    def stop() -> None:
        if stop_raises is not None:
            raise stop_raises()
        if stop_fails:
            raise ConnectionError("stand-in: the session did not stop")

    vars(module)["build_session"] = lambda *_: SimpleNamespace(table=table, catalog=SimpleNamespace(tableExists=exists), stop=stop)
    return module


def topic_reader(payloads: list[dict[str, Any]], appended: bool = True) -> ModuleType:
    """A stand-in for ``replay.service.kafka_io``: the topic holds one message of each payload, with a broker append time unless ``appended`` is false."""
    module = types.ModuleType("replay.service.kafka_io")
    received = [
        SimpleNamespace(partition=0, offset=number, content_id=5, record_name="FeatureReady", payload=payload, appended_ms=1_000 + number if appended else None)
        for number, payload in enumerate(payloads)
    ]
    vars(module)["read_all"] = lambda *_: received
    vars(module)["read_messages"] = lambda *_: iter(received)
    return module


def lost_topic_reader(interrupted: bool = False) -> Mapping[str, ModuleType]:
    """A topic whose read fails with an error whose text holds a value of a message; with ``interrupted`` a SIGINT (``KeyboardInterrupt``) arrives while
    that error is handled, so the error is the interrupt's context."""

    def read_all(*_: Any) -> list[Any]:
        try:
            raise RuntimeError(f"stand-in: a message cannot be decoded {MARKER}")
        except RuntimeError:
            if interrupted:
                raise KeyboardInterrupt from None
            raise

    stand_ins = dict(topic_stand_ins([]))
    vars(stand_ins["replay.service.kafka_io"])["read_all"] = read_all
    vars(stand_ins["replay.service.kafka_io"])["read_messages"] = read_all
    return stand_ins


def topic_stand_ins(payloads: list[dict[str, Any]], appended: bool = True) -> Mapping[str, ModuleType]:
    """The reader of a topic and its decoder, which needs a library that the tests' environment does not hold."""
    decoder = types.ModuleType("replay.service.wire_codec")
    vars(decoder)["Reader"] = lambda _: None
    return {"replay.service.kafka_io": topic_reader(payloads, appended), "replay.service.wire_codec": decoder}


def run_probe(name: str, arguments: list[str], stand_ins: Mapping[str, ModuleType]) -> tuple[int, str]:
    """The probe's exit code and everything that it printed, with its readers stood in."""
    spec = importlib.util.spec_from_file_location(f"probe_under_test_{name}", FOLDER / f"{name}.py")
    if spec is None or spec.loader is None:
        raise ImportError(name)
    module = importlib.util.module_from_spec(spec)
    printed = io.StringIO()
    # A probe runs with its own folder first on the path, as ``python /probe/<name>.py`` puts it there.
    with (
        mock.patch.dict(sys.modules, dict(stand_ins)),
        mock.patch.object(sys, "path", [str(FOLDER), *sys.path]),
        mock.patch.object(sys, "argv", [f"{name}.py", *arguments]),
        contextlib.redirect_stdout(printed),
        contextlib.redirect_stderr(printed),
    ):
        spec.loader.exec_module(module)
        code = module.main()
    return code, printed.getvalue()


FAILED_LAKE = (66, 'FAILED {"every_table_read_or_absent": false}\n')
FAILED_TOPIC = (66, 'FAILED {"every_message_read": false}\n')


class ProbeCase(unittest.TestCase):
    def assert_refused(self, found: tuple[int, str]) -> None:
        """A refusal: an exit code that is not 0, and fixed text and ``false`` only."""
        code, printed = found
        # A fixed message: the probe's reply can hold a row, so a failure never prints it.
        refused = code != 0 and printed == 'REFUSED {"every_row_of_an_admitted_case": false}\n'
        self.assertTrue(refused, "the probe did not give its one fixed refusal")

    def assert_failed(self, expected: tuple[int, str], found: tuple[int, str]) -> None:
        """The probe's one fixed failure line and exit code. A fixed message: the probe's reply can hold a row, so a failure never prints it."""
        self.assertTrue(found == expected, "the probe did not give its one fixed failure line")

    def assert_read(self, found: tuple[int, str]) -> Any:
        code, printed = found
        self.assertTrue(code == 0 and printed.startswith("RESULT "), "the probe gave no result line")
        return json.loads(printed.removeprefix("RESULT "))


@unittest.skipUnless((FOLDER / "read_lake.py").is_file(), "the temporary probes are not in this checkout")
class LakeProbe(ProbeCase):
    def read(self, rows: Mapping[str, list[dict[str, Any]]], arguments: list[str]) -> tuple[int, str]:
        return run_probe("read_lake", arguments, {"spark.session": lake_session(rows)})

    def test_a_row_whose_case_id_is_another_admitted_case_than_its_occurrence_is_refused(self) -> None:
        for table in (TABLES[0], TABLES[2]):
            with self.subTest(table=table):
                rows = {name: [lake_row(name, "908.0", 908)] for name in TABLES}
                rows[table] = [lake_row(table, "908.0", 9101)]
                self.assert_refused(self.read(rows, ["a_branch", ADMITTED]))

    def test_a_row_of_another_case_in_any_table_is_refused_before_anything_is_printed(self) -> None:
        admitted = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        cases = [(table, lake_row(table, f"{HELD_OUT}.0", int(HELD_OUT))) for table in TABLES]
        cases += [(TABLES[0], lake_row(TABLES[0], "908.0", int(HELD_OUT))), (TABLES[1], lake_row(TABLES[1], f"{HELD_OUT}.0", None))]
        cases += [(TABLES[3], {"message": MARKER})]
        for table, row in cases:
            with self.subTest(table=table, row=sorted(row)):
                self.assert_refused(self.read({**admitted, table: [*admitted[table], row]}, ["a_branch", ADMITTED]))

    def test_a_row_of_another_case_is_refused_when_the_snapshot_lookup_after_it_fails(self) -> None:
        admitted = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        for table in TABLES:
            with self.subTest(table=table):
                rows = {**admitted, table: [lake_row(table, f"{HELD_OUT}.0", int(HELD_OUT))]}
                looked_up: list[str] = []
                session = lake_session(rows, lost=table, looked_up=looked_up)
                self.assert_refused(run_probe("read_lake", ["a_branch", ADMITTED], {"spark.session": session}))
                self.assertEqual(table, looked_up[-1], "nothing is looked up after the rows of another case are read")

    def test_a_row_of_another_case_is_refused_before_its_values_are_read(self) -> None:
        for row_json in (MARKER, json.dumps({MARKER: 1})):
            with self.subTest(row_json=row_json[:1]):
                row = {**lake_row(TABLES[0], f"{HELD_OUT}.0", int(HELD_OUT)), "row_json": row_json}
                self.assert_refused(self.read({TABLES[0]: [row]}, ["a_branch", ADMITTED]))

    def test_a_table_that_the_catalog_says_does_not_exist_is_a_result_without_rows(self) -> None:
        rows = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        for table, key in zip(TABLES, ("features", "decisions", "ledgers", "errors"), strict=True):
            with self.subTest(key):
                found = self.assert_read(run_probe("read_lake", ["a_branch", ADMITTED], {"spark.session": lake_session(rows, absent=table)}))
                self.assertEqual({"rows": None, "snapshots": [], "error": "TableNotFound"}, found[key])
                self.assertEqual(3, len([name for name, value in found.items() if name != "branch" and value["rows"] is not None]))

    def test_a_table_that_cannot_be_read_ends_the_probe_with_fixed_text_and_no_result(self) -> None:
        """A read that failed is no table that is not there: nothing of any table is printed, and nothing of the error."""
        rows = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        for table in TABLES:
            sessions = {
                "snapshots": lake_session(rows, lost=table),
                "rows": lake_session(rows, unread=table),
                "catalog": lake_session(rows, unanswered=table),
            }
            for failing, session in sessions.items():
                with self.subTest(table=table, failing=failing):
                    code, printed = run_probe("read_lake", ["a_branch", ADMITTED], {"spark.session": session})
                    self.assert_failed((66, 'FAILED {"every_table_read_or_absent": false}\n'), (code, printed))

    def test_a_stop_of_the_session_that_fails_ends_the_probe_with_the_same_fixed_line_and_no_traceback(self) -> None:
        rows = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        other = {**rows, TABLES[2]: [lake_row(TABLES[2], f"{HELD_OUT}.0", int(HELD_OUT))]}
        sessions = {
            "after a catalog read that failed": lake_session(rows, unanswered=TABLES[1], stop_fails=True),
            "after rows that cannot be read": lake_session(rows, unread=TABLES[0], stop_fails=True),
            "after every table was read": lake_session(rows, stop_fails=True),
            "after rows of another case": lake_session(other, stop_fails=True),
        }
        for case, session in sessions.items():
            with self.subTest(case):
                self.assert_failed(FAILED_LAKE, run_probe("read_lake", ["a_branch", ADMITTED], {"spark.session": session}))

    def test_a_sigint_during_the_stop_after_a_catalog_error_ends_with_the_fixed_line(self) -> None:
        # The catalog error holds a value; a KeyboardInterrupt in the stop would print it in a chained traceback.
        rows = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        for stop in (KeyboardInterrupt, SystemExit, GeneratorExit):
            with self.subTest(stop=stop.__name__):
                session = lake_session(rows, unanswered=TABLES[1], stop_raises=stop)
                self.assert_failed(FAILED_LAKE, run_probe("read_lake", ["a_branch", ADMITTED], {"spark.session": session}))

    def test_a_catalog_reply_that_is_not_true_or_false_is_no_table_that_is_not_there(self) -> None:
        rows = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        for table in TABLES:
            replies: tuple[object, ...] = (None, 0, 1, "", "false", "true", [])
            for reply in replies:
                with self.subTest(table=table, reply=reply):
                    session = lake_session(rows, replies={table: reply})
                    self.assert_failed(FAILED_LAKE, run_probe("read_lake", ["a_branch", ADMITTED], {"spark.session": session}))

    def test_a_session_that_cannot_be_built_or_a_row_that_cannot_be_worked_on_ends_the_same_way(self) -> None:
        def build_session(*_: Any) -> Any:
            raise RuntimeError(f"stand-in: no session {MARKER}")

        no_session = types.ModuleType("spark.session")
        vars(no_session)["build_session"] = build_session
        sessions = {"no session": no_session}
        for row_json in (MARKER, "{}", json.dumps({"features": MARKER})):
            row = {**lake_row(TABLES[0], "908.0", 908), "row_json": row_json}
            sessions[f"feature values of the length {len(row_json)}"] = lake_session({TABLES[0]: [row]})
        for case, session in sessions.items():
            with self.subTest(case):
                self.assert_failed(FAILED_LAKE, run_probe("read_lake", ["a_branch", ADMITTED], {"spark.session": session}))

    def test_a_row_with_no_case_id_is_refused_in_each_table_whose_schema_has_one_and_read_in_the_others(self) -> None:
        rows = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        for table in (TABLES[0], TABLES[2]):
            with self.subTest(table):
                without = {name: value for name, value in lake_row(table, "908.0", 908).items() if name != "case_id"}
                self.assert_refused(self.read({**rows, table: [*rows[table], without]}, ["a_branch", ADMITTED]))
        others = {**rows, TABLES[1]: [lake_row(TABLES[1], "908.0", None)], TABLES[3]: [lake_row(TABLES[3], "908.0", None)]}
        found = self.assert_read(self.read(others, ["a_branch", ADMITTED]))
        self.assertEqual([1, 1], [len(found[key]["rows"]) for key in ("decisions", "errors")])

    def test_the_tables_that_need_a_case_id_are_those_whose_schema_has_the_column(self) -> None:
        schema = {spec.name: [name for name, _ in spec.columns] for spec in stream_rows.TABLES.values()}
        self.assertEqual(sorted(TABLES), sorted(schema))
        wanted = {key for key, table in zip(("features", "decisions", "ledgers", "errors"), TABLES, strict=True) if "case_id" in schema[table]}
        spec = importlib.util.spec_from_file_location("admitted_cases_under_test", FOLDER / "admitted_cases.py")
        if spec is None or spec.loader is None:
            raise ImportError("admitted_cases")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual(wanted, set(module.CASE_ID_TABLES))

    def test_the_rows_of_admitted_cases_are_read(self) -> None:
        rows = {table: [lake_row(table, "908.0", 908)] for table in TABLES}
        found = self.assert_read(self.read(rows, ["a_branch", ADMITTED]))
        self.assertEqual("908.0", found["features"]["rows"][0]["occurrence_id"])

    def test_an_admitted_list_that_is_not_case_numbers_refuses_every_row(self) -> None:
        rows = {TABLES[0]: [lake_row(TABLES[0], "908.0", 908)]}
        for text in ("", "908,x", "908,"):
            with self.subTest(text=text):
                self.assert_refused(self.read(rows, ["a_branch", text]))


@unittest.skipUnless((FOLDER / "read_ready.py").is_file(), "the temporary probes are not in this checkout")
class ReadyProbe(ProbeCase):
    def read(self, payloads: list[dict[str, Any]]) -> tuple[int, str]:
        return run_probe("read_ready", ["kafka:9092", REGISTRY, "a_topic", ADMITTED], topic_stand_ins(payloads))

    def test_a_message_whose_case_id_is_another_admitted_case_than_its_occurrence_is_refused(self) -> None:
        good = {"occurrence_id": "908.0", "case_id": 908, "run_id": MARKER}
        self.assert_refused(self.read([good, {**good, "case_id": 9101}]))

    def test_a_message_of_another_case_is_refused_before_anything_is_printed(self) -> None:
        good = {"occurrence_id": "908.0", "case_id": 908, "run_id": MARKER}
        for change in (
            {"occurrence_id": f"{HELD_OUT}.0", "case_id": int(HELD_OUT)},
            {"case_id": int(HELD_OUT)},
            {"case_id": "908"},
            {"occurrence_id": HELD_OUT},
        ):
            with self.subTest(change=sorted(change)):
                self.assert_refused(self.read([good, {**good, **change}]))

    def test_a_message_of_an_admitted_occurrence_with_no_case_id_is_refused(self) -> None:
        good = {"occurrence_id": "908.0", "case_id": 908, "run_id": MARKER}
        self.assert_refused(self.read([good, {"occurrence_id": "908.0", "run_id": MARKER}]))

    def test_a_read_of_the_topic_that_fails_ends_the_probe_with_fixed_text(self) -> None:
        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted):
                found = run_probe("read_ready", ["kafka:9092", REGISTRY, "a_topic", ADMITTED], lost_topic_reader(interrupted))
                self.assert_failed(FAILED_TOPIC, found)

    def test_every_format_of_the_replay_has_a_case_id(self) -> None:
        for key in FORMATS:
            with self.subTest(key):
                self.assertIn("case_id", [field["name"] for field in schema_of(key)["fields"]])

    def test_the_messages_of_admitted_cases_are_read(self) -> None:
        found = self.assert_read(self.read([{"occurrence_id": "908.0", "case_id": 908}]))
        self.assertEqual([908], [message["payload"]["case_id"] for message in found])


@unittest.skipUnless((FOLDER / "read_bounds.py").is_file(), "the temporary probes are not in this checkout")
class BoundsProbe(ProbeCase):
    def read(self, payloads: list[dict[str, Any]]) -> tuple[int, str]:
        return run_probe("read_bounds", ["kafka:9092", REGISTRY, "a_topic", ADMITTED], topic_stand_ins(payloads))

    def test_an_occurrence_of_another_case_is_refused_before_anything_is_printed(self) -> None:
        good = {"room": 0, "occurrence_id": "908.0", "case_id": 908}
        self.assert_refused(self.read([good, {"room": 1, "occurrence_id": f"{HELD_OUT}.0", "case_id": 908}]))

    def test_a_message_of_an_admitted_occurrence_with_no_case_id_is_refused_before_it_is_counted(self) -> None:
        good = {"room": 0, "occurrence_id": "908.0", "case_id": 908}
        self.assert_refused(self.read([good, {"room": 0, "occurrence_id": "908.0"}]))

    def test_a_read_or_an_aggregation_that_fails_ends_the_probe_with_fixed_text(self) -> None:
        wrong_room = {"room": f"x{MARKER}", "occurrence_id": "908.0", "case_id": 908}
        cases = {"read": lost_topic_reader(), "interrupted read": lost_topic_reader(True), "aggregation": topic_stand_ins([wrong_room])}
        for case, stand_ins in cases.items():
            with self.subTest(case):
                self.assert_failed(FAILED_TOPIC, run_probe("read_bounds", ["kafka:9092", REGISTRY, "a_topic", ADMITTED], stand_ins))

    def test_a_message_of_an_admitted_occurrence_with_another_case_id_is_refused_before_it_is_counted(self) -> None:
        good = {"room": 0, "occurrence_id": "908.0", "case_id": 908}
        cases: dict[str, object] = {"a case that was not admitted": int(HELD_OUT), "a text": "908", "none": None, "another admitted case": 9101}
        for label, case_id in cases.items():
            with self.subTest(label):
                self.assert_refused(self.read([good, {**good, "case_id": case_id}]))

    def test_every_message_is_checked_before_any_is_aggregated(self) -> None:
        """A room that is no number and a message with no append time make the aggregation raise, with the value in its error."""
        other = {"room": f"x{MARKER}", "occurrence_id": f"{HELD_OUT}.0", "case_id": int(HELD_OUT)}
        for appended in (True, False):
            with self.subTest(appended=appended):
                self.assert_refused(run_probe("read_bounds", ["kafka:9092", REGISTRY, "a_topic", ADMITTED], topic_stand_ins([other], appended)))

    def test_the_bounds_of_admitted_cases_are_read(self) -> None:
        found = self.assert_read(self.read([{"room": 0, "occurrence_id": "9101.0", "case_id": 9101}]))
        self.assertEqual(["9101.0"], [bound["occurrence_id"] for bound in found])


if __name__ == "__main__":
    unittest.main()
