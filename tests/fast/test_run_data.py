"""What an end-to-end run may put out is decided in one place (``tests.fast.run_data``), by one class for each runner.

A development run starts its output only after one check: every case that its lake, plan or manifest holds is in the development set, which the frozen
patient split gives for the cases of the pinned clinical table. A sealed run puts out no value that a case gives: each observation is a sealed value. The
clinical tables of these tests are synthetic: made-up case and patient numbers, with a column of marker text that no code may keep.

Failure modes covered here:

- A clinical file that is not the pinned one gave the development set, or its rows or numbers reached the refusal.
- A case of a test-set patient, or a case that the table lacks, was admitted, or its number reached the record.
- An empty case list was admitted, so a run that read nothing passed the check.
- A development run saved or printed its record without the check, or after the check refused it.
- A sealed run saved an observation that is a free text.
- A runner with no class ran and saved its record.
- A save of a run in the table did not get the shared scan of its final texts.
- A sealed run took a text of a job's reply as proven because it had the shape of a resource name (``named``), and saved a marker that was the name of a
  fact, a key of a document or the name of an attachment: keys and names were not checked as values are.
- A print that failed rewrote the record with a plain observation, and the rewrite did not check the output class again.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.sample.split import is_development
from tests.e2e import run_record
from tests.e2e.run_record import Record
from tests.fast import closed_reply, data_cache, run_data, run_save
from tests.fast.closed_reply import Checked, Fields, ListOf, keys_open
from tests.fast.sealed_record import confirm_id, sealed_observed
from tests.fast.temporary_folders import private_tempdir

MARKER = "9134207"
PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED = run_data.written(["a step", "control", "it holds"])


def patients(development: bool, count: int) -> list[int]:
    found = [number for number in range(700_000, 700_400) if is_development(number) == development]
    return found[:count]


class Table(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="run_data_"))).resolve()
        dev, held = patients(True, 3), patients(False, 1)
        self.cases = {81001: dev[0], 81002: dev[1], 81003: dev[2], 81004: held[0]}
        rows = [f"{case},{patient},{MARKER}" for case, patient in self.cases.items()]
        self.clinical = self.root / "clinical_data.csv"
        self.clinical.write_text("﻿caseid,subjectid,death_inhosp\n" + "\n".join(rows) + "\n", encoding="utf-8")
        self.original = self.clinical.read_bytes()
        self.expected = self.digest()
        self.enterContext(mock.patch.object(run_data, "pinned_clinical", lambda: (len(self.original), self.expected)))
        for target in (run_record, run_save):
            self.enterContext(mock.patch.object(target, "ROOT", self.root))

    def digest(self) -> str:
        return hashlib.sha256(self.clinical.read_bytes()).hexdigest()

    def record(self, slug: str) -> Record:
        return Record(feature=run_data.written("a trial run"), slug=slug, rerun=run_data.written("none"))

    def saved(self, record: Record) -> tuple[int, str, dict[str, Any]]:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            code = run_save.save_run(record, [run_data.written("a log line")], {}, runs=self.root / "runs")
        (path,) = sorted((self.root / "runs").rglob("record.json"))
        text = "".join(item.read_text() for item in sorted(path.parent.iterdir())) + printed.getvalue()
        return code, text, json.loads(path.read_text())


class DevelopmentSet(Table):
    def test_the_set_is_the_cases_of_the_development_patients_of_the_pinned_table(self) -> None:
        self.assertEqual(frozenset({81001, 81002, 81003}), run_data.development_set(self.clinical))

    def test_a_file_that_is_not_the_pinned_one_is_refused_with_a_fixed_code(self) -> None:
        self.clinical.write_bytes(self.original.replace(b"81004", b"81005"))
        with self.assertRaises(run_data.DataRefused) as raised:
            run_data.development_set(self.clinical)
        self.assertEqual(run_data.CLINICAL_UNVERIFIED, str(raised.exception))
        self.assertIsNone(raised.exception.__cause__)

    def test_a_pinned_file_that_cannot_be_read_as_the_table_is_refused_with_the_same_code(self) -> None:
        for content in (b"caseid,patient\n81001,1\n", b"caseid,subjectid\n81001,%s\n" % MARKER.encode() + b"x,1\n", b"\xff\xfe\n"):
            with self.subTest(content=content):
                self.original = content
                self.clinical.write_bytes(content)
                self.expected = self.digest()
                with self.assertRaises(run_data.DataRefused) as raised:
                    run_data.development_set(self.clinical)
                self.assertEqual(run_data.CLINICAL_UNVERIFIED, str(raised.exception))

    def test_a_missing_file_is_refused_with_the_same_code(self) -> None:
        with self.assertRaises(run_data.DataRefused) as raised:
            run_data.development_set(self.root / "absent.csv")
        self.assertEqual(run_data.CLINICAL_UNVERIFIED, str(raised.exception))


class Admission(Table):
    def test_development_cases_are_admitted_and_the_run_is_saved(self) -> None:
        record = self.record("silver_signals")
        self.assertTrue(run_data.admit(record, [81002, 81001], self.clinical))
        record.expect("a step", "control", "it holds", "it held 3 rows", True)
        code, _, stored = self.saved(record)
        self.assertEqual((0, "pass"), (code, stored["outcome"]))

    def test_a_test_set_case_an_unknown_case_or_no_case_is_refused_and_named_nowhere(self) -> None:
        for cases in ([81001, 81004], [81001, 81999], [], [81001, True], ["81001"], [81001.0]):
            with self.subTest(cases=cases):
                self.setUp()
                record = self.record("silver_signals")
                self.assertFalse(run_data.admit(record, cases, self.clinical))
                record.expect("a step", "control", "it holds", f"case 81004 and 81999 of {MARKER}", True)
                record.limits.append("a limit with 81004")
                code, text, stored = self.saved(record)
                self.assertEqual((1, "fail"), (code, stored["outcome"]))
                self.assertEqual([run_data.NOT_ADMITTED], [item["observed"] for item in stored["observations"]])
                for value in ("81001", "81004", "81999", MARKER, str(self.cases[81004])):
                    self.assertNotIn(value, text)

    def test_a_development_run_that_never_asked_is_withheld(self) -> None:
        record = self.record("stream_features")
        record.expect("a step", "control", "it holds", f"value {MARKER}", True)
        code, text, stored = self.saved(record)
        self.assertEqual((1, [run_data.NOT_ADMITTED]), (code, [item["observed"] for item in stored["observations"]]))
        self.assertNotIn(MARKER, text)

    def test_the_check_alone_is_no_observation_of_the_run_so_a_run_that_did_nothing_after_it_fails(self) -> None:
        record = self.record("silver_signals")
        self.assertTrue(run_data.admit(record, [81001], self.clinical))
        code, _, stored = self.saved(record)
        self.assertEqual((1, "fail"), (code, stored["outcome"]))
        self.assertIn(run_record.NO_RUN_OBSERVATION, [item["case"] for item in stored["observations"]])

    def test_an_admission_is_of_its_record_only(self) -> None:
        self.assertTrue(run_data.admit(self.record("silver_signals"), [81001], self.clinical))
        other = self.record("silver_signals")
        other.expect("a step", "control", "it holds", "it held", True)
        self.assertEqual(1, self.saved(other)[0])

    def test_a_lake_with_no_case_keyed_table_is_admitted_by_name(self) -> None:
        record = self.record("catalog_proof")
        run_data.admit_no_case_tables(record)
        record.expect("a step", "control", "it holds", "it held", True)
        self.assertEqual(0, self.saved(record)[0])
        with self.assertRaises(ValueError):
            run_data.admit_no_case_tables(self.record("silver_signals"))


class Synthetic(Table):
    def declared(self, numbers: set[int]) -> Any:
        return mock.patch.object(run_data, "SYNTHETIC_CASES", {"stream_host": frozenset(numbers)})

    def test_a_declared_synthetic_case_that_the_table_does_not_hold_is_admitted_for_its_runner_only(self) -> None:
        with self.declared({99001}):
            self.assertTrue(run_data.admit(self.record("stream_host"), [81001, 99001], self.clinical))
            self.assertFalse(run_data.admit(self.record("silver_signals"), [81001, 99001], self.clinical))

    def test_an_undeclared_synthetic_number_is_refused(self) -> None:
        with self.declared({99001}):
            record = self.record("stream_host")
            self.assertFalse(run_data.admit(record, [81001, 99002], self.clinical))
        self.assertNotIn("99002", str(record.observations))

    def test_a_declared_number_that_the_table_holds_refuses_the_whole_admission_with_a_fixed_code(self) -> None:
        for held in (81001, 81004):
            with self.subTest(held=held), self.declared({99001, held}):
                self.setUp()
                record = self.record("stream_host")
                self.assertFalse(run_data.admit(record, [81002, 99001], self.clinical))
                code, text, stored = self.saved(record)
                self.assertEqual((1, [run_data.NOT_ADMITTED]), (code, [item["observed"] for item in stored["observations"]]))
                self.assertNotIn(str(held), text)

    def test_the_declared_synthetic_numbers_are_the_late_probe_s_two_and_the_growth_night_s_one(self) -> None:
        probe = frozenset({9101, 9102})
        self.assertEqual({"stream_features": probe, "stream_host": probe, "gold_dimensions": frozenset({900000001})}, dict(run_data.SYNTHETIC_CASES))
        self.assertTrue(all(run_data.CLASSES[name].output == run_data.DEVELOPMENT for name in run_data.SYNTHETIC_CASES))


class Sealed(Table):
    def test_sealed_values_are_saved(self) -> None:
        record = self.record("silver_cases")
        record.expect(PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED, sealed_observed({"it held": True}, exit_code=0), True)
        code, _, stored = self.saved(record)
        self.assertEqual((0, "pass"), (code, stored["outcome"]))

    def test_a_free_text_observation_withholds_the_run(self) -> None:
        for observed in (f"rows {MARKER}", str(sealed_observed({"it held": True}))):
            with self.subTest(observed=observed):
                self.setUp()
                record = self.record("silver_cases")
                record.expect(PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED, observed, True)
                code, text, stored = self.saved(record)
                self.assertEqual((1, [run_data.UNSEALED]), (code, [item["observed"] for item in stored["observations"]]))
                self.assertNotIn(MARKER, text)

    def test_a_development_run_can_be_made_sealed_and_never_the_other_way(self) -> None:
        record = self.record("bronze_clinical_lab")
        run_data.seal(record)
        record.expect("a step", "control", "it holds", f"rows {MARKER}", True)
        self.assertEqual([run_data.UNSEALED], [item["observed"] for item in self.saved(record)[2]["observations"]])
        self.assertEqual(run_data.SEALED, run_data.class_of(record))
        sealed = self.record("silver_cases")
        self.assertFalse(run_data.admit(sealed, [81004], self.clinical))
        self.assertEqual(run_data.SEALED, run_data.class_of(sealed))

    def test_a_manifest_check_in_a_sealed_run_uses_the_same_set(self) -> None:
        record = self.record("bronze_host")
        self.assertTrue(run_data.admit(record, [81001, 81002], self.clinical))
        self.assertFalse(run_data.admit(record, [81001, 81004], self.clinical))
        self.assertTrue(all(run_data.is_sealed(item.observed) for item in record.observations))

    def test_the_shared_scan_reads_the_final_texts_of_a_run_of_the_table(self) -> None:
        record = self.record("silver_cases")
        record.expect(PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED, sealed_observed({"it held": True}), True)
        record.limits.append(run_data.written("case 908 is in the test set"))
        _, text, stored = self.saved(record)
        self.assertEqual([run_save.SET_NAME_SCAN.case], [item["case"] for item in stored["observations"]])
        self.assertNotIn("908 is", text)

    def test_numbers_that_a_run_names_as_held_out_join_the_scan(self) -> None:
        record = self.record("silver_labels")
        run_data.hold_out(record, {"990001"})
        record.expect(PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED, sealed_observed({"it held": True}), True)
        record.limits.append(run_data.written("the label of 990001"))
        _, text, stored = self.saved(record)
        self.assertEqual(1, len(stored["observations"]))
        self.assertNotIn("990001", text)


class SealedTexts(Table):
    """The class of a run is checked on every text that it saves: not on its observations alone."""

    def sealed(self) -> Record:
        record = self.record("silver_cases")
        record.expect(PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED, sealed_observed({"it held": True}), True)
        return record

    def put(self, record: Record, log: list[str] | None = None, files: dict[str, str] | None = None) -> tuple[int, str, list[str]]:
        printed = io.StringIO()
        attachments = {name: (lambda text=text: text) for name, text in (files or {}).items()}
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            code = run_save.save_run(record, log or [], attachments, runs=self.root / "runs")
        (path,) = sorted((self.root / "runs").rglob("record.json"))
        text = "".join(item.read_text() for item in sorted(path.parent.iterdir())) + printed.getvalue()
        return code, text, [item["observed"] for item in json.loads(path.read_text())["observations"]]

    def refused(self, record: Record, log: list[str] | None = None, files: dict[str, str] | None = None) -> None:
        code, text, observed = self.put(record, log, files)
        self.assertEqual(1, code, observed)
        self.assertNotIn(MARKER, text)
        self.assertEqual([run_data.UNTYPED], observed)

    def test_a_log_line_or_an_attachment_that_the_shared_code_cannot_prove_withholds_the_run(self) -> None:
        for label, log, files in (
            ("log", [f"rows {MARKER}"], None),
            ("attachment", None, {"notes.json": f'{{"rows": {MARKER}}}\n'}),
            ("log made of a sealed text", [f"{sealed_observed({'it held': True})} and {MARKER}"], None),
        ):
            with self.subTest(label):
                self.setUp()
                self.refused(self.sealed(), log, files)

    def test_a_limit_a_command_a_fact_or_a_cleanup_text_that_the_shared_code_cannot_prove_withholds_the_run(self) -> None:
        changes: dict[str, Callable[[Record], object]] = {
            "limit": lambda record: record.limits.append(f"{MARKER} rows"),
            "command": lambda record: record.commands.append(f"docker compose {MARKER}"),
            "fact": lambda record: record.environment.update(stalls=MARKER),
            "cleanup": lambda record: setattr(record, "cleanup", f"removed {MARKER}"),
        }
        for label, change in changes.items():
            with self.subTest(label):
                self.setUp()
                record = self.sealed()
                change(record)
                self.refused(record)

    def test_an_observation_name_a_record_name_or_a_rerun_command_that_the_shared_code_cannot_prove_withholds_the_run(self) -> None:
        changes: dict[str, Callable[[Record], object]] = {
            "case": lambda record: record.expect(f"case {MARKER}", PROVEN_STEP, PROVEN_EXPECTED, sealed_observed({"it held": True}), True),
            "step": lambda record: record.expect(PROVEN_CASE, f"{MARKER}", PROVEN_EXPECTED, sealed_observed({"it held": True}), True),
            "expected": lambda record: record.expect(PROVEN_CASE, PROVEN_STEP, f"it counts {MARKER} rows", sealed_observed({"it held": True}), True),
            "feature": lambda record: setattr(record, "feature", f"a run over {MARKER} rows"),
            "rerun": lambda record: setattr(record, "rerun", f"run --case {MARKER}"),
        }
        for label, change in changes.items():
            with self.subTest(label):
                self.setUp()
                record = self.sealed()
                change(record)
                self.refused(record)

    def test_a_blocked_reason_that_the_shared_code_cannot_prove_withholds_the_run(self) -> None:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            code = run_save.save_run(self.sealed(), [], {}, runs=self.root / "runs", blocked=lambda: f"the job refused ({MARKER})")
        (path,) = sorted((self.root / "runs").rglob("record.json"))
        text = "".join(item.read_text() for item in sorted(path.parent.iterdir())) + printed.getvalue()
        self.assertEqual(1, code)
        self.assertNotIn(MARKER, text)
        self.assertEqual([run_data.UNTYPED], [item["observed"] for item in json.loads(path.read_text())["observations"]])

    def test_no_file_ever_holds_a_text_that_the_shared_code_cannot_prove_whenever_it_appears(self) -> None:
        """The check runs at each place of the save that writes: before the first file, before the record and after the record, when a reason appears late."""
        for label, appears_with in (("there from the start", ""), ("a reason after the label", "retention.json"), ("a reason after the record", "record.json")):
            with self.subTest(label):
                self.setUp()
                texts: list[str] = []
                reached: list[bool] = []

                def put(path: Path, text: str, texts: list[str] = texts, reached: list[bool] = reached, appears_with: str = appears_with) -> None:
                    texts.append(text)
                    run_save.write_text(path, text)
                    reached.extend([True] if appears_with and path.name.startswith(appears_with) else [])

                def reason(reached: list[bool] = reached) -> str:
                    return f"the job refused ({MARKER})" if reached else ""

                log = [] if appears_with else [f"rows {MARKER}"]
                printed = io.StringIO()
                with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
                    code = run_save.save_run(self.sealed(), log, {}, runs=self.root / "runs", blocked=reason, write=put)
                self.assertEqual((1, bool(appears_with)), (code, bool(reached)))
                self.assertNotIn(MARKER, "".join(texts) + printed.getvalue())

    def test_the_texts_that_the_shared_code_can_prove_are_saved(self) -> None:
        record = self.sealed()
        record.limits = run_data.written(["local Docker only"])
        record.commands.append(sealed_observed(words=["docker", "compose"]))
        record.environment = run_data.written({"target": "local Docker"})
        record.environment.update(sealed_observed({"stalled": False}).facts)
        record.cleanup = run_data.joined([run_data.written("the project is removed"), sealed_observed({"scratch removed": True})])
        log = [run_data.written("== the run"), sealed_observed(words=["docker", "info"], exit_code=0)]
        script = self.root / "runner.py"
        script.write_text("print('a script')\n")
        record.environment[run_data.written("project")] = run_data.named("{}", run_data.made(run_data.written("p6-recon-"), run_data.run_token(3)))
        files = {
            run_data.written("facts.json"): run_data.document(record.environment),
            run_data.written("runner.py.txt"): run_data.source_text(script),
        }
        code, text, observed = self.put(record, log, files)
        self.assertEqual(0, code, observed)
        self.assertIn("scratch removed True", text)

    def test_each_fixed_observation_of_the_shared_code_is_one_that_a_sealed_run_can_save(self) -> None:
        shared: dict[str, Callable[[Record], object]] = {
            "no observation of its own": lambda record: record.require_observation(),
            "a reply outside its closed form": closed_reply.refuse,
            "the development data check": lambda record: run_data.admit(record, [81001], self.clinical),
            "the check of a run with no case table": lambda record: run_data.admit_no_case_tables(record),
        }
        for label, add in shared.items():
            with self.subTest(label):
                self.setUp()
                slug = "catalog_proof" if "no case table" in label else "silver_cases"
                record = self.record(slug)
                run_data.seal(record)
                add(record)
                _, _, observed = self.put(record)
                self.assertNotIn(run_data.UNTYPED, observed)
                self.assertNotIn(run_data.UNSEALED, observed)

    def test_a_document_that_holds_a_value_of_no_proof_is_not_made(self) -> None:
        for value in (int(MARKER), f"rows {MARKER}", [f"{MARKER}"]):
            with self.subTest(value=value), self.assertRaises(ValueError):
                run_data.document({"stalls": value})

    def test_only_a_text_a_list_or_a_mapping_is_written_text_and_a_join_of_an_unproved_text_proves_nothing(self) -> None:
        with self.assertRaises(ValueError):
            run_data.written(int(MARKER))  # type: ignore[call-overload]
        self.assertFalse(run_data.is_typed(run_data.joined([run_data.written("a"), f"b {MARKER}"])))
        for value in (int(MARKER), MARKER, f"rows {MARKER}", ["a_name", MARKER]):
            with self.subTest(value=value):
                self.assertFalse(run_data.is_typed(run_data.named("rows: {}", value)))
        self.assertFalse(run_data.is_typed(f"{run_data.written('a')}"))

    def test_a_value_that_only_has_the_shape_of_a_resource_name_is_not_proven_by_named(self) -> None:
        for value in (f"synthetic_marker_{MARKER}", f"case-{MARKER}", f"/rows/{MARKER}", "a" * 64, [f"p6_run_{MARKER}"]):
            with self.subTest(value=value):
                self.assertFalse(run_data.is_typed(run_data.named("kept: {}", value)))

    def test_a_name_that_the_run_composed_for_a_resource_of_its_own_is_proven_and_nothing_else_is_made(self) -> None:
        private_tempdir(self)
        with mock.patch("secrets.token_hex", lambda _: "0123ab"):
            token = run_data.run_token(3)
        prefix = run_data.made(run_data.written("p5h_"), token)
        name = run_data.made(prefix, run_data.written("_c"), run_data.RunCounter().next())
        self.assertEqual("p5h_0123ab_c1", name)
        self.assertTrue(run_data.is_typed(run_data.named("kept: {} {}", [name], True)))
        for value in (MARKER, "a sentence about rows", f"rows {MARKER}", int(MARKER)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                run_data.made(value)

    def test_the_form_of_a_name_alone_grants_no_origin(self) -> None:
        """A text that a service replied has the form of a name, with a fixed prefix too, and no part of it is the run's."""
        token = run_data.run_token(3)
        replied = f"synthetic_marker_{MARKER}"
        for parts in (
            (replied,),
            (f"run-{replied}",),
            (run_data.written("run-"), replied),
            (run_data.written("p5h_"), str(token)),
            (run_data.written("p5h_"), MARKER),
            (run_data.written("p5h_"), int(MARKER)),
            (run_data.written("p5h_"), sealed_observed({"held": True})),
        ):
            with self.subTest(parts=parts), self.assertRaises(ValueError):
                run_data.made(*parts)
        self.assertEqual("trunk", run_data.one_of("trunk", ("trunk", "a")))
        self.assertTrue(run_data.is_typed(run_data.one_of("a", ("trunk", "a"))))
        for value in (replied, int(MARKER), None):
            with self.subTest(value=value), self.assertRaises(ValueError) as raised:
                run_data.one_of(value, ("trunk", "a"))  # type: ignore[arg-type]
            self.assertNotIn(MARKER, str(raised.exception))

    def test_a_form_with_a_check_of_its_own_leaves_its_keys_open_and_saves_nothing(self) -> None:
        anything = Checked(lambda _: True)
        for form in (anything, {"notes": anything}, ListOf(anything), Fields({"notes": anything})):
            with self.subTest(form=form):
                self.assertTrue(keys_open(form))
                with self.assertRaises(ValueError):
                    run_data.formed({"notes": {f"rows_{MARKER}": True}}, form)
                with self.assertRaises(ValueError):
                    run_save.closed(form)
        named = Fields({"seconds": float, "tag": str})
        self.assertIn('"seconds": 1.5', run_data.formed({"seconds": 1.5}, named))
        for value in (1.5, True):
            with self.subTest(value=value), self.assertRaises(ValueError):
                run_data.formed({f"rows_{MARKER}": value}, named)
        with self.assertRaises(ValueError):
            run_data.formed({"seconds": "1.5"}, named)

    def test_a_fact_whose_name_the_shared_code_cannot_prove_withholds_the_run(self) -> None:
        for label, add in (
            ("a fact set by hand", lambda record: record.environment.update({f"rows_{MARKER}": run_data.written("a value")})),
            ("a fact of a mapping", lambda record: setattr(record, "environment", {f"rows_{MARKER}": run_data.written("a value")})),
        ):
            with self.subTest(label):
                self.setUp()
                record = self.sealed()
                add(record)
                self.refused(record)

    def test_the_names_of_written_facts_and_of_sealed_facts_are_proven(self) -> None:
        held = confirm_id("a" * 64, "a" * 64)
        if held is None:
            self.fail("the ID is confirmed")
        facts = {**run_data.written({"target": "local"}), **sealed_observed({"stalled": False}, confirmed={"merged_hash": held}).facts}
        self.assertEqual({"target", "stalled", "merged_hash"}, set(facts))
        self.assertTrue(all(run_data.is_typed(key) and run_data.is_typed(value) for key, value in facts.items()), facts)

    def test_a_document_with_a_key_that_the_shared_code_cannot_prove_is_not_made(self) -> None:
        for value in ({f"rows_{MARKER}": run_data.written("a")}, {run_data.written("a"): {f"rows_{MARKER}": True}}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                run_data.document(value)
        self.assertIn('"a": true', run_data.document({run_data.written("a"): True}))

    def test_a_closed_form_that_leaves_its_keys_open_forms_no_attachment_and_declares_no_evidence(self) -> None:
        open_form = {"snapshots": closed_reply.MapOf(r"[a-z_0-9]+", int)}
        with self.assertRaises(ValueError):
            run_data.formed({"snapshots": {f"rows_{MARKER}": 1}}, open_form)
        with self.assertRaises(ValueError):
            run_save.closed(open_form)

    def test_an_attachment_whose_name_the_shared_code_cannot_prove_withholds_the_run_and_is_named_nowhere(self) -> None:
        code, text, observed = self.put(self.sealed(), None, {f"rows_{MARKER}.json": run_data.document({})})
        self.assertEqual((1, [run_data.UNTYPED]), (code, observed))
        self.assertNotIn(MARKER, text + " ".join(str(path) for path in (self.root / "runs").rglob("*")))

    def test_a_print_that_fails_is_saved_as_a_proven_observation(self) -> None:
        code, observed = self.printed_to_a_broken_console(self.sealed(), lambda record: None)
        self.assertEqual((1, "stopped by OSError"), (code, observed[-1]), observed)
        self.assertNotIn(run_data.UNSEALED, observed)

    def test_the_rewrite_after_a_failed_print_checks_the_class_of_the_run_again(self) -> None:
        added: list[bool] = []

        def add(record: Record) -> None:
            if not added:
                added.append(True)
                record.expect(PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED, f"rows {MARKER}", True)

        code, observed = self.printed_to_a_broken_console(self.sealed(), add)
        self.assertEqual((1, run_data.UNSEALED), (code, observed[0]), observed)

    def printed_to_a_broken_console(self, record: Record, before_the_failure: Callable[[Record], None]) -> tuple[int, list[str]]:
        """Save ``record`` with a console that fails at its first write, after ``before_the_failure`` changed the record. Gives the exit code and the
        observations of the saved record, and checks that no file of the folder holds the marker."""

        class Broken(io.StringIO):
            def write(self, text: str) -> int:
                before_the_failure(record)
                raise OSError("the console is closed")

        with contextlib.redirect_stdout(Broken()), contextlib.redirect_stderr(io.StringIO()):
            code = run_save.save_run(record, [], {}, runs=self.root / "runs")
        (path,) = sorted((self.root / "runs").rglob("record.json"))
        self.assertNotIn(MARKER, "".join(item.read_text() for item in path.parent.iterdir()))
        stored = json.loads(path.read_text())
        self.assertNotEqual("pass", stored["outcome"])
        return code, [item["observed"] for item in stored["observations"]]

    def test_a_development_run_keeps_its_plain_texts(self) -> None:
        record = self.record("silver_signals")
        self.assertTrue(run_data.admit(record, [81001], self.clinical))
        record.expect("a step", "control", "it holds", "it held", True)
        record.limits.append("a plain limit")
        code, _, observed = self.put(record, ["a plain log line"], {"notes.json": "{}\n"})
        self.assertEqual(0, code, observed)


class EvidenceFiles(Table):
    """A run that saves into a folder which holds its evidence puts out that evidence too, so the save reads each file of the folder. A withheld save removes
    exactly what the run's creation journal made in the folder (``data_cache.remove_created``), at any depth: the evidence that the run wrote through the
    save layer, with a held-out value, does not stay. It sweeps nothing and never removes a link, and what no journal holds stays, whether the run placed
    the folder (``run_save.new_folder``) or not."""

    SAVED = ("record.json", "retention.json", "log.txt")

    def put(self, record: Record, plant: Callable[[Path], None], *, placed: bool = True, **given: Any) -> tuple[int, str, list[str], Path]:
        """``save_run`` into a folder of the run (made by ``new_folder`` with the placement of the started run, or a plain folder when not ``placed``) that
        ``plant`` has filled."""
        runs = self.root / "runs"
        printed = io.StringIO()
        made: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            if placed:
                folder = run_save.new_folder(record, runs, placement=placement)
            else:
                folder = runs / "given"
                folder.mkdir(parents=True)
            made.append(folder)
            plant(folder)
            return run_save.save_run(record, [], {}, folder=folder, runs=runs, **given)

        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            code = data_cache.started(body, runs)
        folder = made[0]
        text = "".join((folder / name).read_text() for name in self.SAVED if (folder / name).is_file()) + printed.getvalue()
        saved = folder / "record.json"
        # A save that cannot remove what the run wrote writes no record (rule D-N4.8).
        observed = [item["observed"] for item in json.loads(saved.read_text())["observations"]] if saved.is_file() else []
        return code, text, observed, folder

    def sealed(self) -> Record:
        record = self.record("bronze_host")
        record.expect(PROVEN_CASE, PROVEN_STEP, PROVEN_EXPECTED, sealed_observed({"it held": True}), True)
        return record

    def development(self) -> Record:
        record = self.record("stream_host")
        self.assertTrue(run_data.admit(record, [81001], self.clinical))
        record.expect("a step", "control", "it holds", "it held", True)
        return record

    @staticmethod
    def writing(**files: str) -> Callable[[Path], None]:
        """Evidence that the run writes through the save layer, which the creation journal holds."""

        def plant(folder: Path) -> None:
            for name, text in files.items():
                run_save.write_text(folder / name, text)

        return plant

    @staticmethod
    def raw(**files: str) -> Callable[[Path], None]:
        """Files that no journal holds."""

        def plant(folder: Path) -> None:
            for name, text in files.items():
                (folder / name).write_text(text)

        return plant

    def test_a_loose_file_of_the_folder_that_the_run_did_not_declare_withholds_the_run_and_does_not_stay(self) -> None:
        for kind in ("sealed", "development"):
            with self.subTest(kind=kind):
                self.setUp()
                record = getattr(self, kind)()
                run_data.hold_out(record, {MARKER})
                code, text, observed, folder = self.put(record, self.writing(**{"planted.json": f'{{"case": {MARKER}}}\n'}))
                self.assertEqual(1, code, observed)
                self.assertNotIn(MARKER, text)
                self.assertEqual((False, [run_data.EVIDENCE]), ((folder / "planted.json").exists(), observed))

    def test_a_file_in_a_folder_inside_the_folder_does_not_stay_and_a_link_is_never_removed(self) -> None:
        for kind in ("sealed", "development"):
            with self.subTest(kind=kind):
                self.setUp()
                record = getattr(self, kind)()
                run_data.hold_out(record, {MARKER})
                outside = self.root / "outside"
                outside.mkdir()
                (outside / "kept.txt").write_text("keep")

                def plant(folder: Path, outside: Path = outside) -> None:
                    data_cache.make_folder(folder / "inside")
                    data_cache.make_folder(folder / "inside" / "deeper")
                    run_save.write_text(folder / "inside" / "planted.json", f'{{"case": {MARKER}}}\n')
                    run_save.write_text(folder / "inside" / "deeper" / "planted.json", f'{{"case": {MARKER}}}\n')
                    (folder / "to_outside").symlink_to(outside, target_is_directory=True)
                    data_cache.make_folder(folder / "kept")
                    (folder / "kept" / "to_file").symlink_to(outside / "kept.txt")
                    run_save.write_text(folder / "kept" / "planted.json", f'{{"case": {MARKER}}}\n')

                code, text, observed, folder = self.put(record, plant)
                # A link inside a folder that the run made stays and fails the save closed (rules D-N4.7 and D-N4.8): no record is written.
                self.assertEqual((1, [], False), (code, observed, (folder / "record.json").exists()))
                self.assertIn(data_cache.LEFT_BEHIND, text)
                self.assertNotIn(MARKER, text)
                self.assertEqual(
                    (False, True, True, False, "keep"),
                    (
                        (folder / "inside").exists(),
                        (folder / "to_outside").is_symlink(),
                        (folder / "kept" / "to_file").is_symlink(),
                        (folder / "kept" / "planted.json").exists(),
                        (outside / "kept.txt").read_text(),
                    ),
                )

    def test_a_withheld_save_removes_a_folder_that_the_run_placed_whole_and_otherwise_only_what_the_journal_holds(self) -> None:
        for placed in (True, False):
            with self.subTest(placed=placed):
                self.setUp()
                record = self.sealed()
                run_data.hold_out(record, {MARKER})
                written = self.writing(**{"written.json": f'{{"case": {MARKER}}}\n'})
                raw = self.raw(**{"planted.json": f'{{"case": {MARKER}}}\n'})

                def plant(folder: Path, written: Callable[[Path], None] = written, raw: Callable[[Path], None] = raw) -> None:
                    written(folder)
                    raw(folder)

                code, _, observed, folder = self.put(record, plant, placed=placed)
                self.assertEqual(
                    (1, [run_data.EVIDENCE], False, not placed), (code, observed, (folder / "written.json").exists(), (folder / "planted.json").is_file())
                )

    def test_declared_evidence_is_kept_and_a_file_that_differs_from_its_declaration_is_not(self) -> None:
        for label, kept in (("as written", '{"hash": "a"}\n'), ("changed", f'{{"hash": "{MARKER}"}}\n')):
            with self.subTest(label):
                self.setUp()
                record = self.development()
                code, text, observed, folder = self.put(
                    record, self.writing(**{"lake.json": kept}), evidence={"lake.json": run_save.same_text('{"hash": "a"}\n')}
                )
                if label == "as written":
                    self.assertEqual((0, True), (code, (folder / "lake.json").is_file()), observed)
                else:
                    self.assertEqual((1, [run_data.EVIDENCE], False), (code, observed, (folder / "lake.json").exists()))
                    self.assertNotIn(MARKER, text)

    def test_a_sealed_run_keeps_evidence_of_a_closed_form_only(self) -> None:
        good = '{"snapshot_id": 12}\n'
        for label, content, accepts, wanted in (
            ("closed form", good, run_save.closed({"snapshot_id": int}), 0),
            ("a field more", f'{{"snapshot_id": 12, "case": {MARKER}}}\n', run_save.closed({"snapshot_id": int}), 1),
            ("only the text as written", good, run_save.same_text(good), 1),
        ):
            with self.subTest(label):
                self.setUp()
                record = self.sealed()
                code, text, observed, folder = self.put(
                    record, self.writing(**{"data_version.json": content}), evidence={run_data.written("data_version.json"): accepts}
                )
                self.assertEqual(wanted, code, observed)
                self.assertNotIn(MARKER, text)
                self.assertEqual(wanted == 0, (folder / "data_version.json").is_file())

    def test_declared_evidence_is_read_by_the_scan_of_the_run(self) -> None:
        record = self.sealed()
        run_data.hold_out(record, {MARKER})
        code, text, _, folder = self.put(
            record,
            self.writing(**{"data_version.json": f'{{"snapshot_id": {MARKER}}}\n'}),
            evidence={run_data.written("data_version.json"): run_save.closed({"snapshot_id": int})},
        )
        self.assertEqual((1, False), (code, (folder / "data_version.json").exists()))
        self.assertNotIn(MARKER, text)

    def test_a_sealed_run_that_declares_evidence_by_a_name_that_the_shared_code_cannot_prove_is_withheld(self) -> None:
        record = self.sealed()
        code, text, observed, folder = self.put(
            record, self.writing(**{f"rows_{MARKER}.json": '{"snapshot_id": 12}\n'}), evidence={f"rows_{MARKER}.json": run_save.closed({"snapshot_id": int})}
        )
        self.assertEqual((1, [run_data.UNTYPED]), (code, observed))
        self.assertNotIn(MARKER, text + " ".join(str(path) for path in folder.rglob("*")))


class Classes(Table):
    def test_a_runner_with_no_class_runs_nothing_and_is_refused(self) -> None:
        record = self.record("unlisted_runner")
        ran: list[bool] = []

        def save() -> int:
            return run_save.save_run(record, [MARKER], {}, runs=self.root / "runs", echo=False)

        code = run_save.controlled_run(record, lambda: ran.append(True), save)
        (path,) = (self.root / "runs").rglob("record.json")
        stored = json.loads(path.read_text())
        self.assertEqual((1, [], [run_data.NO_CLASS]), (code, ran, [item["observed"] for item in stored["observations"]]))
        self.assertNotIn(MARKER, "".join(item.read_text() for item in path.parent.iterdir()))

    def test_every_runner_of_the_table_has_one_of_the_two_classes(self) -> None:
        self.assertEqual({run_data.DEVELOPMENT, run_data.SEALED}, {policy.output for policy in run_data.CLASSES.values()})


if __name__ == "__main__":
    unittest.main()
