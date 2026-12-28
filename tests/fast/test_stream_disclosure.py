"""The streaming runners put out no case that a run did not admit, and a run that ends is cleaned up once.

The runners stay untracked, so each test skips when the runner is not on this machine. No Docker runs: each command is a stand-in.

Failure modes covered here:

- The output of a command, which holds lake rows, was written to the log before any row was checked.
- A lake or ready topic that held a case outside the run was read as the run's own, and the case reached the record.
- A refused replay plan printed the case that it refused, which could be a test-set case.
- A stop during the end of a local streaming run ran the end a second time.
- A batch reply with exactly the asked case and cutoff held another text in a row's reasons, digest or eligibility, and the parity failure saved and printed
  it. The same held for the lake probe's reading counts, the plant script's keys, the bounds reader's times, the fault file, the topic's partitions and the
  replay's manifest: a field that no check had read reached the record.
- The decoder runner took any JSON object as a job's reply, so a field or a key that nobody asked for could be printed into its record.
"""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import signal
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.process import CompletedProcess
from tests.e2e.run_record import ROOT, Record
from tests.fast import run_minimal, run_registry
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import import_runner
from tests.fast.test_runner_bound_replies import lake_document, plant_reply
from tests.fast.test_runner_bronze_host import checks_document

HELD_OUT = "565"
RUN_HEX = "0a1b2c3d"
PROJECT = f"stream-{RUN_HEX}"
MARKER = "763846271"
PRESENT = (ROOT / "tests" / "e2e" / "stream_host.py").is_file() and (ROOT / "tests" / "e2e" / "stream_features.py").is_file()


def lake_reply(case: str) -> str:
    """A lake reply in its closed form with one feature row of ``case``, whose run ID is the marker."""
    document = lake_document()
    document["features"]["rows"][0].update({"occurrence_id": f"{case}.0", "case_id": int(case), "run_id": MARKER})
    for name in ("decisions", "ledgers"):
        document[name] = {"rows": [], "snapshots": []}
    return "RESULT " + json.dumps(document) + "\n"


def minimal_record(slug: str, *modules: Any) -> run_minimal.MinimalRecord:
    """A record of the minimal form whose sources are the runners' files, as a run's record has them."""
    return run_minimal.MinimalRecord(feature="test", slug=slug, rerun="none", sources=tuple(Path(module.__file__) for module in modules))


def values_in_texts(record: run_minimal.MinimalRecord) -> list[str]:
    """Each case, step, expectation or value name of an observation that no source of the record writes."""
    written = run_minimal.literals_of(record.sources)
    texts = [text for item in record.observations for text in (item.case, item.step, item.expected)]
    texts += [name for item in record.observations for group in getattr(item, "values", {}).values() for name in group]
    return [text for text in texts if text not in written]


def kept_text(record: run_minimal.MinimalRecord) -> str:
    """Everything that the record holds, as text."""
    return json.dumps(dataclasses.asdict(record), default=str)


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class LakeRows(unittest.TestCase):
    def host_stack(self, output: str) -> Any:
        module = import_runner("stream_host")
        stack = object.__new__(module.HostStack)
        stack.record = minimal_record("stream_host", module)
        stack.admitted = frozenset({908})
        # The stack's Docker commands go through the run's Docker step gate (round 7), over a run record of its own.
        stack.registry = gate_record()
        stack.registry.add("container", f"{PROJECT}-probe", f"{run_registry.COMPOSE_LABEL}={PROJECT}")

        def answer(_program: str, words: list[str], **_: Any) -> CompletedProcess[str]:
            # The gate's own listings of the project show nothing that is there; every other command prints the reply.
            return CompletedProcess(words, 0, "" if "--no-trunc" in words else output, "")

        self.enterContext(mock.patch.object(module, "run_command", answer))
        # A Compose command's words after its verb, sent as one through the host's Docker (the gate takes only a Docker subcommand first, rule G1).
        words = ("compose", "--project-name", PROJECT, "run")
        stack.compose = stack.one_off = lambda *arguments, **keywords: stack.docker(*words, *arguments, timeout=keywords.get("timeout", 60))
        return stack

    def test_a_row_of_a_case_outside_the_run_is_refused_and_nothing_of_it_is_kept(self) -> None:
        stack = self.host_stack(lake_reply(HELD_OUT))
        module = import_runner("stream_host")
        with self.assertRaises(module.Blocked) as raised:
            stack.lake("b")
        kept = kept_text(stack.record) + str(raised.exception)
        self.assertNotIn(MARKER, kept)
        self.assertNotIn(HELD_OUT, kept)

    def test_a_row_of_an_admitted_case_is_read_and_nothing_of_the_reply_is_kept(self) -> None:
        stack = self.host_stack(lake_reply("908"))
        self.assertEqual(908, stack.lake("b")["features"]["rows"][0]["case_id"])
        self.assertNotIn(MARKER, kept_text(stack.record))

    def test_the_ready_messages_and_the_occurrence_bounds_of_a_case_outside_the_run_are_refused(self) -> None:
        module = import_runner("stream_host")
        for name, reply in (
            ("ready_messages", [{"payload": {"occurrence_id": f"{HELD_OUT}.0", "case_id": int(HELD_OUT)}, "partition": 0, "offset": 0}]),
            ("occurrence_bounds", [{"room": 0, "occurrence_id": f"{HELD_OUT}.0", "first_us": 1, "last_us": 2, "messages": 1}]),
        ):
            with self.subTest(name):
                stack = self.host_stack("RESULT " + json.dumps(reply) + "\n")
                with self.assertRaises(module.Blocked) as raised:
                    getattr(stack, name)("topic")
                self.assertNotIn(HELD_OUT, kept_text(stack.record) + str(raised.exception))

    def test_the_occurrence_bounds_of_an_admitted_case_are_read_though_a_bound_has_no_case_id(self) -> None:
        bound = {"room": 0, "occurrence_id": "908.0", "first_us": 1, "last_us": 2, "messages": 1, "clock": "log_append_time"}
        stack = self.host_stack("RESULT " + json.dumps([bound]) + "\n")
        self.assertEqual([bound], stack.occurrence_bounds("topic"))

    def test_each_probe_gets_the_admitted_cases_and_its_refusal_blocks_the_run_as_outside_it(self) -> None:
        module, features = import_runner("stream_host"), import_runner("stream_features")
        for name, argument in (("lake", "a_branch"), ("ready_messages", "a_topic"), ("occurrence_bounds", "a_topic")):
            with self.subTest(name):
                stack = object.__new__(module.HostStack)
                stack.record, stack.admitted = minimal_record("stream_host", module), frozenset({9101, 908})
                sent: list[tuple[str, ...]] = []

                def probe(*words: str, sent: list[tuple[str, ...]] = sent, **_: Any) -> CompletedProcess[str]:
                    sent.append(words)
                    return CompletedProcess([], 65, 'REFUSED {"every_row_of_an_admitted_case": false}\n', "")

                stack.compose = stack.one_off = probe
                with self.assertRaises(module.Blocked) as raised:
                    getattr(stack, name)(argument)
                self.assertEqual(features.OUTSIDE_THE_RUN, raised.exception.reason)
                self.assertEqual([(argument, "908,9101")], [words[-2:] for words in sent])

    def test_only_rows_of_admitted_cases_are_of_the_run(self) -> None:
        module = import_runner("stream_features")
        admitted = frozenset({908, 9101})
        self.assertTrue(module.of_the_run([{"occurrence_id": "908.0", "case_id": 908}, {"occurrence_id": "9101.0"}], admitted, case_id_required=False))
        self.assertFalse(module.of_the_run([{"occurrence_id": "9101.0"}], admitted, case_id_required=True))
        rows: dict[str, object] = {
            "an occurrence of a case that was not admitted": {"occurrence_id": "565.0"},
            "a case ID that was not admitted": {"occurrence_id": "908.0", "case_id": 565},
            "a case ID as text": {"occurrence_id": "908.0", "case_id": "908"},
            "no occurrence ID": {"case_id": 908},
            "an occurrence ID with no number": {"occurrence_id": "908"},
            "an occurrence ID with no case": {"occurrence_id": "x.0"},
            "no row": None,
        }
        # Fixed labels and messages: a failure prints no row and no case ID.
        for label, row in rows.items():
            with self.subTest(label):
                self.assertFalse(module.of_the_run([row], admitted, case_id_required=False), "a row that is not of the run was taken")


def expected_rows(module: Any, *cases: int) -> dict[str, Any]:
    return {f"f{case}": module.Expected(f"f{case}", 0, f"{case}.0", case, 60_000_000, 1, False, "run", "v") for case in cases}


def batch_reply(module: Any, cases: dict[str, Any], cutoffs: tuple[int, ...] = (60_000_000,)) -> dict[str, Any]:
    """A reply of the batch probe: for each case, a row at each cutoff and every coverage count set to the number given for the case."""
    row = {"sha256": "a" * 64, "eligible": True, "reasons": []}
    return {
        "cases": {
            case: {"rows": {str(cutoff): row for cutoff in cutoffs}, "coverage": dict.fromkeys(module.COVERAGE_NAMES, count)} for case, count in cases.items()
        }
    }


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class BatchReplies(unittest.TestCase):
    """The coverage of the compared cutoffs is counted over the cases that were asked for, and over no other."""

    def asked(self, reply: dict[str, Any]) -> tuple[Any, Any]:
        module = import_runner("stream_features")
        return module, lambda: module.batch_for(SimpleNamespace(batch_values=lambda request: reply), expected_rows(module, 908))

    def test_a_reply_of_exactly_the_cases_and_cutoffs_asked_for_is_counted(self) -> None:
        module = import_runner("stream_features")
        _, call = self.asked(batch_reply(module, {"908": 2}))
        batch, coverage = call()
        self.assertEqual((1, 2), (len(batch), coverage["cutoffs_with_duplicate"]))

    def test_a_reply_with_another_case_cannot_supply_the_coverage_of_an_admitted_case_that_has_none(self) -> None:
        module = import_runner("stream_features")
        for label, reply in (
            ("a case more", batch_reply(module, {"908": 0, "1147": 5})),
            ("a case less", batch_reply(module, {"1147": 5})),
            ("a cutoff more", batch_reply(module, {"908": 2}, (60_000_000, 120_000_000))),
            ("no map of cases", {"cases": [batch_reply(module, {"908": 2})]}),
            ("a coverage count that is a text", batch_reply(module, {"908": MARKER})),
            ("a coverage count that is a truth value", batch_reply(module, {"908": True})),
        ):
            with self.subTest(label):
                _, call = self.asked(reply)
                with self.assertRaises(module.Blocked) as raised:
                    call()
                self.assertNotIn("1147", str(raised.exception))


TEXT_MARKER = f"synthetic-{MARKER}"


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class BatchRowFields(unittest.TestCase):
    """Each field of a row of the batch probe is checked before it is used, and a difference from the stream is a fixed diagnostic."""

    def test_a_row_field_of_another_form_blocks_the_run_without_the_field(self) -> None:
        module = import_runner("stream_features")
        good = {"sha256": "a" * 64, "eligible": False, "reasons": ["waveform_invalid_second"]}
        control = batch_reply(module, {"908": 2})
        control["cases"]["908"]["rows"] = {"60000000": good}
        batch, _ = module.batch_for(SimpleNamespace(batch_values=lambda _: control), expected_rows(module, 908))
        self.assertEqual(("waveform_invalid_second",), batch[("908.0", 60_000_000)].reasons)
        for label, change in (
            ("another reason", {"reasons": [TEXT_MARKER]}),
            ("a reason twice", {"reasons": ["waveform_invalid_second", "waveform_invalid_second"]}),
            ("reasons that are a text", {"reasons": TEXT_MARKER}),
            ("a digest of another form", {"sha256": TEXT_MARKER}),
            ("an eligibility that is a text", {"eligible": TEXT_MARKER}),
            ("a field more", {"note": TEXT_MARKER}),
        ):
            with self.subTest(label):
                reply = batch_reply(module, {"908": 2})
                reply["cases"]["908"]["rows"] = {"60000000": {**good, **change}}
                with self.assertRaises(module.Blocked) as raised:
                    module.batch_for(SimpleNamespace(batch_values=lambda _, reply=reply: reply), expected_rows(module, 908))
                self.assertNotIn(MARKER, str(raised.exception))

    def test_a_difference_from_the_batch_is_named_without_a_value_of_either_side(self) -> None:
        module = import_runner("stream_features")
        batch = {("908.0", 60_000_000): module.BatchRow("a" * 64, True, ("waveform_invalid_second",))}
        row = {"occurrence_id": "908.0", "cutoff_case_time_us": 60_000_000, "features_sha256": "b" * 64, "warning_eligible": False,
               "eligibility_reasons": [TEXT_MARKER]}  # fmt: skip
        found = module.batch_problems({"features": {"rows": [row]}}, batch)
        self.assertEqual(2, len(found), found)
        for text in (MARKER, "a" * 12, "waveform_invalid_second", "True"):
            self.assertNotIn(text, " ".join(found))


def printed_of(record: Record) -> str:
    return " ".join(f"{item.case} {item.step} {item.expected} {item.observed}" for item in record.observations)


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class OtherReplyFields(unittest.TestCase):
    """The other replies of the streaming runners: a field is checked in its closed form, or only a flag about it is recorded."""

    def test_the_coverage_counts_and_the_ledger_counts_are_recorded_as_flags(self) -> None:
        module, replay = import_runner("stream_features"), import_runner("stack_replay")
        record = minimal_record("stream_features", module, replay)
        manifest = SimpleNamespace(occurrences={}, events={})
        covered = {name: int(MARKER) for name in module.REQUIRED_COVERAGE}
        lake = {"ledgers": {"rows": [{"counts_json": json.dumps({"on_time": int(MARKER)})}]}, "decisions": {"rows": []}}
        stand_ins = {
            "control_run": lambda *_a: (None, manifest, "", None),
            "expected_features": lambda *_a: {},
            "batch_for": lambda *_a: ({}, covered),
            "complete": lambda *_a, **_k: (lake, 1),
            "lake_problems": lambda *_a: [],
            "reconcile": lambda *_a, **_k: 0,
            "decision_counts": lambda _: {"too_late": 0, "duplicate": 0, "after_case_end": 0},
            "tag_run": lambda *_a, **_k: None,
        }
        stack = SimpleNamespace(new_input_topic=lambda _: "i", new_output_topic=lambda _: "o", token=RUN_HEX, ready_messages=lambda _: [])
        with contextlib.ExitStack() as patches:
            for name, value in stand_ins.items():
                patches.enter_context(mock.patch.object(module, name, value))
            module.control(stack, record, None, {"feature_ready": 1}, None)
        self.assertEqual(5, len(record.observations))
        self.assertNotIn(MARKER, kept_text(record))
        self.assertEqual([], values_in_texts(record))

    def test_a_reading_of_the_lake_probe_that_differs_is_named_without_its_value(self) -> None:
        module = import_runner("stream_features")
        key = {"run_id": "r", "room": 0, "occurrence_id": "9101.0", "late": False, "base": 60.0}
        rows = {("r", 0, "9101.0", cutoff): {"hr_valid_count": int(MARKER), "hr_min": float(MARKER)} for cutoff in (60_000_000, 120_000_000)}
        found = module.isolation_problems(rows, [key])
        self.assertEqual(4, len(found), found)
        self.assertNotIn(MARKER, " ".join(found))

    def test_a_reply_of_the_plant_script_of_another_form_blocks_the_run_before_it_is_used(self) -> None:
        module = import_runner("stream_features")
        identity = module.make_run_id("stream", f"late:{RUN_HEX}")
        reply = plant_reply(identity, module.make_run_id("stream", f"late_two:{RUN_HEX}"), "i")
        key, others = reply["keys"][0], reply["keys"][1:]

        class Accepted(Exception):
            pass

        def accepted(_: str) -> str:
            raise Accepted

        def planted(document: dict[str, Any]) -> None:
            stack = SimpleNamespace(
                new_input_topic=lambda _: "i",
                compose=lambda *_a, **_k: None,
                one_off=lambda *_a, **_k: None,
                up=lambda *_a, **_k: None,
                result_line=lambda *_a: document,
                new_output_topic=accepted,
                token=RUN_HEX,
            )
            module.late_and_isolation(stack, minimal_record("stream_features", module), {})

        with self.assertRaises(Accepted):
            planted(reply)
        for label, change in (
            ("another run", {"run_id": TEXT_MARKER}),
            ("another occurrence", {"occurrence_id": f"9101.{MARKER}"}),
            ("another case", {"case_id": int(HELD_OUT)}),
            ("a room that is a text", {"room": TEXT_MARKER}),
            ("a field more", {"note": TEXT_MARKER}),
        ):
            with self.subTest(label):
                with self.assertRaises(module.Blocked) as raised:
                    planted({**reply, "keys": [{**key, **change}, *others]})
                self.assertNotIn(MARKER, str(raised.exception))

    def test_bounds_of_another_form_are_refused_and_an_unplanned_occurrence_is_counted_only(self) -> None:
        module = import_runner("stream_host")
        bound = {"room": 0, "occurrence_id": "908.0", "first_us": 1, "last_us": 2, "messages": 1, "clock": "log_append_time"}
        for label, change in (("a time that is a text", {"first_us": TEXT_MARKER}), ("a field more", {"note": TEXT_MARKER}),
                              ("another clock", {"clock": TEXT_MARKER})):  # fmt: skip
            with self.subTest(label):
                stack = object.__new__(module.HostStack)
                stack.record, stack.admitted = minimal_record("stream_host", module), frozenset({908})
                stack.compose = stack.one_off = lambda *_a, **_k: None
                stack.result_line = lambda *_a, change=change: [{**bound, **change}]
                with self.assertRaises(module.Blocked) as raised:
                    stack.occurrence_bounds("topic")
                self.assertNotIn(MARKER, str(raised.exception))
        found = module.bounds_problems([{**bound, "occurrence_id": f"908.{MARKER}"}], {"908.0": 0})
        self.assertEqual(2, len(found), found)
        self.assertNotIn(MARKER, " ".join(found))

    def test_the_saved_state_digest_and_the_partitions_of_the_topic_are_not_quoted(self) -> None:
        module = import_runner("stream_host")
        found = module.saved_state_problems(TEXT_MARKER, "c" * 64)
        found += module.room_map_problems({"0": [int(MARKER)], str(int(MARKER)): [1]}, rooms=1, partitions=10)
        self.assertEqual(3, len(found), found)
        self.assertNotIn(MARKER[:6], " ".join(found))

    def test_a_manifest_that_the_run_record_does_not_call_for_is_refused_without_its_texts(self) -> None:
        module = import_runner("stack_replay")
        from replay.events.identity import marker_event_id
        from replay.events.manifest import ExpectedEvent, ExpectedOccurrence, Manifest
        from replay.events.payload import payload_digest

        run = "replay_0123abcd"
        marker = marker_event_id(run, 0, "908.0", "case_end", 5)
        payload = {"run_id": run, "room": 0, "occurrence_id": "908.0", "case_id": 908, "event_id": marker, "replay_time_us": 1,
                   "marker": "CASE_END", "case_time_us": 5}  # fmt: skip
        good = Manifest(run, "a" * 64, 1, 1, 2, {"908.0": ExpectedOccurrence(0, 1, 0)},
                        {marker: ExpectedEvent(marker, "case_end", 0, "908.0", 1, True, payload_digest(payload), payload)})  # fmt: skip
        changes = (
            ("another occurrence", {"occurrences": {f"908.{MARKER}": ExpectedOccurrence(0, 1, 0)}, "events": {}}),
            ("a start that is a text", {"occurrences": {"908.0": ExpectedOccurrence(0, json.loads(json.dumps(TEXT_MARKER)), 0)}}),
            ("a window that is a text", {"window_start_us": TEXT_MARKER}),
            ("a marker of another ID", {"events": {TEXT_MARKER: ExpectedEvent(TEXT_MARKER, "case_end", 0, "908.0", 1, True, "a" * 64,
                                                                             {"case_time_us": 5})}}),
            ("another run", {"run_id": TEXT_MARKER}),
        )  # fmt: skip

        def built(manifest: Any) -> Any:
            case = object.__new__(module.Case)
            case.name, case.document = "control", {"run_id": run, "rooms": 2, "cases": [908, 1147]}
            case.stack = SimpleNamespace(read_run_file=lambda _: manifest.to_json())
            case.command = lambda *_a, **_k: CompletedProcess([], 0, "", "")
            return case.build_manifest()

        self.assertEqual(run, built(good).run_id)
        for label, change in changes:
            with self.subTest(label):
                with self.assertRaises(module.Blocked) as raised:
                    built(dataclasses.replace(good, **change))
                self.assertNotIn(MARKER, str(raised.exception))

    def test_the_positions_of_a_replay_that_was_killed_are_recorded_as_a_flag(self) -> None:
        module = import_runner("stack_replay")
        record = minimal_record("stack_replay", module)
        position = SimpleNamespace(ordinal=1, __repr__=lambda self: TEXT_MARKER)

        class Positions(dict[int, Any]):
            def __repr__(self) -> str:
                return TEXT_MARKER

        state = SimpleNamespace(finished=False, positions=Positions({0: position}))
        report = SimpleNamespace(ok=True, duplicate_count=1, missing_ids=(), payload_mismatches=(), unexpected_ids=(), conflicting_duplicates=())

        class FakeCase:
            name, record_name, state_dir = "restart", "restart.json", "/s"

            def __init__(self, *_: Any) -> None:
                self.freeze = lambda: CompletedProcess([], 0, "", "")
                self.build_manifest = lambda: None
                self.state = lambda: state
                self.observe = lambda: ""
                self.report = lambda *_a: report

        removed: list[str] = []

        def removal(name: str) -> bool:
            removed.append(name)
            return True

        stack = SimpleNamespace(
            env={}, project="p", registry=SimpleNamespace(overridden=lambda *_: None, declared_container=lambda project, service: f"{project}-{service}-1"),
            compose=lambda *_a, **_k: None, one_off=lambda *_a, **_k: None, up=lambda *_a, **_k: None, running_file=lambda _: "",
            docker=lambda *_a, **_k: CompletedProcess([], 0, "0", ""), remove_container=removal, ok=lambda result, _: result,
        )  # fmt: skip
        self.enterContext(mock.patch.object(module, "Case", FakeCase))
        self.enterContext(mock.patch.object(module, "KILL_DEADLINE_SECONDS", 0))
        module.restart_run(stack, record, SimpleNamespace(small_cases=(908,), small_window=60))
        self.assertIn("killed in the middle of a case", [item.step for item in record.observations])
        self.assertEqual(["p-replay-1"], removed)
        self.assertNotIn(MARKER, kept_text(record))
        self.assertEqual([], values_in_texts(record))


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class ChildOutput(unittest.TestCase):
    """What a command of the streaming runners printed reaches no record, log, blocked reason or console: they hold exit codes, flags and counts."""

    def completed(self, code: int = 0) -> CompletedProcess[str]:
        return CompletedProcess([], code, f"{MARKER} on the output\n", f"{MARKER} on the error output\n")

    def test_a_command_that_fails_blocks_the_run_without_what_it_printed(self) -> None:
        module = import_runner("stack_replay")
        case = object.__new__(module.Case)
        case.name, case.observed_stages, case.observed_texts = "control", set(), {}
        case.command = lambda *_a, **_k: self.completed(1)
        for call in (case.build_manifest, case.observe):
            with self.subTest(call=call.__name__), self.assertRaises(module.Blocked) as raised:
                call()
            self.assertNotIn(MARKER, str(raised.exception))
            self.assertEqual(1, raised.exception.exit_code)

    def test_the_control_run_records_no_output_of_the_replay(self) -> None:
        module = import_runner("stack_replay")
        completed = self.completed
        report = SimpleNamespace(
            ok=True, duplicate_count=0, missing_ids=(), payload_mismatches=(), unexpected_ids=(), first_send_detail="at the first instant", first_send_ok=True
        )
        observed = json.dumps({"messages": 0, "content_ids": {}, "room_partitions": {}, "topics": [], "replay_time_regressions": 0})
        manifest = SimpleNamespace(events={}, occurrences={}, window_start_us=0, window_end_us=0)

        class FakeCase:
            def __init__(self, stack: Any, name: str, document: dict[str, Any]) -> None:
                self.name, self.record_name = name, f"{name}.json"

            def freeze(self) -> CompletedProcess[str]:
                return completed()

            def schedule(self) -> Any:
                return SimpleNamespace(first_due_us=0, sha256="a")

            def observe(self, stage: str = "after") -> str:
                return observed

            def silent(self, observed_text: str) -> bool:
                return True

            def state(self) -> Any:
                return None if not hasattr(self, "played") else SimpleNamespace(finished=True, schedule_sha256="a")

            def build_manifest(self) -> Any:
                return manifest

            def command(self, name: str, *extra: str, timeout: float = 0) -> CompletedProcess[str]:
                self.played = True
                return completed()

            def report(self, *_: Any) -> Any:
                return report

            def in_image_compare(self) -> CompletedProcess[str]:
                return completed()

        run_dir = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="control_")))
        (run_dir / "control.json").write_text(json.dumps({"speed": module.SPEED}))
        record = minimal_record("stack_replay", module)
        stack = SimpleNamespace(run_dir=run_dir, input_topic="replay_events")
        self.enterContext(mock.patch.object(module, "Case", FakeCase))
        self.enterContext(mock.patch.object(module, "describe_overlap", lambda _: True))
        module.control_run(stack, record, dict.fromkeys(module.FORMATS, 1), SimpleNamespace(control_cases=(908,), control_window=60))
        self.assertIn("control run", [item.step for item in record.observations])
        self.assertNotIn(MARKER, kept_text(record) + "".join(record.report_lines()))
        self.assertEqual([], values_in_texts(record))


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class CatalogProofOutput(unittest.TestCase):
    def test_what_docker_and_trino_print_in_the_limit_and_read_only_checks_is_recorded_as_flags(self) -> None:
        module = import_runner("catalog_proof")
        record = run_minimal.MinimalRecord(feature="t", slug="catalog_proof", rerun="none", sources=(Path(str(module.__file__)),))
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="disclosure_proof_"))), "0a1b2c3d")
        stack = SimpleNamespace(
            docker_out=lambda *_a, **_k: (0, TEXT_MARKER), container=lambda _: "c", target=SimpleNamespace(run=lambda *_a, **_k: (0, TEXT_MARKER, ""))
        )
        trino = SimpleNamespace(query=lambda _: [[int(MARKER)]])
        proof = module.Proof(stack, None, trino, record, registry, "main", "pin.env")
        proof.rows_at_tag = 10
        proof.limits_and_users({})
        with mock.patch.object(module, "refused", lambda _: SimpleNamespace(error_name="PERMISSION_DENIED")):
            proof.read_only()
        self.assertEqual(5, len(record.observations))
        self.assertNotIn(MARKER, printed_of(record))


def decoder_document(branch: str) -> dict[str, Any]:
    """A reply of the decoder job's ``write`` on ``branch``, with every field that the job prints."""
    checks = checks_document()
    return {
        "branch": branch, "branch_hash": "a" * 64, "base": "main", "cases": [908], "manifest": {"key": "k", "version_id": "v", "sha256": "a" * 64},
        "tables": {"tracks": {"snapshot_id": 1, "rows": 2, "checksum": "3", "duplicate_keys": 0}}, "parallelism": 1, "passes": "grouped",
        "seconds": {"check": 1.0, "tracks": 1.0, "total": 2.0}, "memory_limit_mib": 1, "container_peak_mib": None, "largest_worker_peak_mib": 1,
        "library_reads": {"tracks_header": 1}, "versions": {"spark": "4.1.4", "python": "3.14.0"}, "uid": 1, "checked_hash": "a" * 64,
        "passed": True, "checks": checks,
    }  # fmt: skip


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class DecoderReplies(unittest.TestCase):
    def decoded(self, document: dict[str, Any]) -> tuple[dict[str, Any], Record]:
        module = import_runner("bronze_decode")
        run = object.__new__(module.Run)
        run.registry = SimpleNamespace(add=lambda *_: None)
        run.record = Record(feature="t", slug="bronze_decode", rerun="none")
        run.job = lambda *_a, **_k: (0, "RESULT " + json.dumps(document) + "\n", results.line("exited_0"), 1.0)
        return run.decode("bronze_a_0123ab", "reference.json", (908,))[1], run.record

    def test_the_decoder_reply_is_read_in_its_closed_form_only(self) -> None:
        good = decoder_document("bronze_a_0123ab")
        self.assertEqual(good, self.decoded(good)[0])
        for label, change in (
            ("a field more", {"note": TEXT_MARKER}),
            ("another pass in its times", {"seconds": {TEXT_MARKER: 1.0}}),
            ("another read count", {"library_reads": {TEXT_MARKER: 1}}),
            ("another table", {"tables": {TEXT_MARKER: good["tables"]["tracks"]}}),
        ):
            with self.subTest(label):
                result, record = self.decoded({**good, **change})
                self.assertEqual(({}, [False]), (result, [item.passed for item in record.observations]))
                self.assertNotIn(MARKER, printed_of(record))


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class PlanRefusals(unittest.TestCase):
    def test_a_refused_plan_names_no_case(self) -> None:
        for name in ("stream_host", "stream_features", "stack_replay"):
            if not (ROOT / "tests" / "e2e" / f"{name}.py").is_file():
                continue
            with self.subTest(runner=name):
                module = import_runner(name)
                printed = io.StringIO()
                # The check that each runner's refusal reads: the streaming runners' also refuses a control without the parity case.
                check = "control_plan_problems" if "control_plan_problems" in vars(module) else "plan_problems"
                with (
                    mock.patch.object(module, check, lambda *_a, **_k: [f"control: case {HELD_OUT} is not a development case"]),
                    contextlib.redirect_stderr(printed),
                    contextlib.redirect_stdout(printed),
                ):
                    self.assertEqual(1, module.main([]) if name != "stream_host" else module.main(["--landed-cache", "/nonexistent"]))
                self.assertNotIn(HELD_OUT, printed.getvalue())
                self.assertIn("refuse", printed.getvalue())


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class OneEndOfAStreamingRun(unittest.TestCase):
    def test_a_stop_during_the_teardown_of_a_local_streaming_run_blocks_it_and_the_teardown_runs_once(self) -> None:
        module = import_runner("stream_features")
        removals: list[str] = []

        class Cleaner:
            catalog_data: run_registry.Entry | None = None

            def __init__(self, registry: run_registry.Registry) -> None:
                self.registry = registry

            def remove(self, entry: run_registry.Entry) -> bool:
                removals.append(entry.name)
                os.kill(os.getpid(), signal.SIGINT)
                return True

            def read_back(self, keep: Any = ()) -> bool:
                return True

            # The teardown's settling of launched one-offs and its check before the folders go: nothing was launched here, and every container is gone.
            def settle_launched(self, keep: Any = ()) -> None:
                return None

            def confirm_gone(self, keep: Any = ()) -> bool:
                return True

        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        every_case = frozenset(range(1, 6389))
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stream_end_"))).resolve()
        reference = root / "reference.json"
        reference.write_text("{}")
        stand_ins = {
            "EVIDENCE_RUNS": root / "runs",
            "cleaner_of": Cleaner,
            "free_memory_bytes": lambda *_: 10**12,
            "recorded_state": lambda *_: ("a" * 40, "b" * 64),
            "fill_landed_cache": lambda *_: {"clinical_data.csv": reference},
            "build_landed_copy": lambda *_: (None, reference),
            "build_image": lambda registry, image, _: registry.created(registry.add("image", image)),
            "StreamStack": lambda *_a, **_k: SimpleNamespace(start=lambda: None),
            "RegistryClient": lambda *_: None,
            "NessieClient": lambda *_: None,
            "seed_old_lifecycle": lambda _: 0,
            "registered_formats": lambda *_: {},
            "upgraded_lifecycle": lambda *_: None,
            "late_and_isolation": lambda *_: None,
        }
        from tests.e2e import run_record
        from tests.fast import run_data

        patches: list[Any] = [mock.patch.object(module, name, value) for name, value in stand_ins.items()]
        patches += [mock.patch.object(run_data, "pinned_cases", lambda _: (every_case, every_case)), mock.patch.object(run_record, "ROOT", root)]
        # The clean-start listing of Docker is stood in: it reaches no engine.
        patches.append(mock.patch.object(run_registry, "names_unused", lambda *_: True))
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for patch in patches:
                stack.enter_context(patch)
            code = module.main(["--only", "late"])
        (folder,) = (root / "runs").iterdir()
        record = json.loads((folder / "record.json").read_text())
        steps = [json.loads(line)["step"] for line in (folder / "journal.jsonl").read_text().splitlines()]
        self.assertEqual((1, "blocked: interrupted"), (code, record["outcome"]))
        self.assertEqual(len(steps), len(set(steps)))
        # The run's two removable resources are removed once each; its image tag is kept by design (owner decision B), so the cleaner removes no image.
        self.assertEqual(2, len(removals))


if __name__ == "__main__":
    unittest.main()
