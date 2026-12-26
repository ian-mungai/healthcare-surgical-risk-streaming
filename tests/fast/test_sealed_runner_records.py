"""What the outcome runners record after a comparison with Nessie fails or when a stand-in answers a value that is not a flag, tested on the runners' own code.

The runners stay untracked, so each test skips when its runner is not on this machine. Docker, Nessie and Spark are stand-ins.

Failure modes covered here (fix round 4, owner decision D):

- The Silver cases runner passed the tag of a merge (full and sample) without comparing all seven snapshot IDs of the verify result with Nessie at the tag:
  a wrong laboratory snapshot ID passed.
- The Silver signals and hypotension runners read the snapshot IDs from Nessie a second time after the accepted call. A read that fails (a timeout) is a
  ``None``. The runner still prints the reported ID, caches ``None`` as a fact and returns the result for the next case. It records the flag of the comparison
  and returns nothing.
- The Silver cases and patient split runners print the value that a stand-in answered for a flag field (a count, text) instead of whether the value is ``True``.
- A runner prints or saves a raw value that a stand-in or a result holds, whatever the field is.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.sample.candidates import CANDIDATES_FILE, read_candidates
from tests.fast import run_minimal, run_registry
from tests.fast import test_silver_acceptance as accept
from tests.fast.outcome_accept import CASES_SNAPSHOT_TABLES
from tests.fast.runner_import import import_runner
from tests.fast.silver_accept import Catalog
from tests.fast.test_runner_catalog_facts import FakeNessie as TaggedNessie
from tests.fast.test_silver_runner_records import FakeNessie, FakeStack, bind_build_pair, done_for

E2E = Path(__file__).resolve().parents[1] / "e2e"
MERGED = "d" * 64
MARKERS = ("60917", "77123", "SECRET_4417", "4417")


def runner(name: str) -> ModuleType:
    return import_runner(name)


def minimal_record(module: ModuleType) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug=module.__name__.rsplit(".", 1)[-1], rerun="none", sources=(Path(str(module.__file__)),))


def saved(run: Any) -> str:
    return json.dumps(asdict(run.record))


class CasesTag(unittest.TestCase):
    """``tag`` of the Silver cases runner passes only when all seven snapshot IDs that the verify named are the ones Nessie holds at the tag, for both
    labels, and no ID reaches the record."""

    def run_of(self, held: dict[str, int], label: str) -> Any:
        module = runner("silver_cases")
        run = module.Run.__new__(module.Run)
        run.nessie = TaggedNessie({f"p6_{label}_run": MERGED}, held, [])
        run.record, run.trunk, run.sample_trunk = minimal_record(module), "trunk", "sample_trunk"
        run.tag_name = lambda base: f"p6_{label}_run"
        return run

    def verdicts(self, run: Any) -> list[bool]:
        return [item.passed for item in run.record.observations]

    def test_seven_ids_that_nessie_holds_at_the_tag_pass_the_full_and_the_sample_tag(self) -> None:
        held = {table: 60917 for table in CASES_SNAPSHOT_TABLES}
        for label in ("full", "sample"):
            with self.subTest(label):
                run = self.run_of(held, label)
                run.tag(MERGED, label, dict(held))
                self.assertEqual([True], self.verdicts(run), saved(run))
                for value in ("60917", MERGED):
                    self.assertNotIn(value, saved(run))

    def test_a_wrong_snapshot_id_for_any_one_of_the_seven_tables_fails_the_case(self) -> None:
        held = {table: 3 for table in CASES_SNAPSHOT_TABLES}
        for label in ("full", "sample"):
            for table in CASES_SNAPSHOT_TABLES:
                with self.subTest(label=label, table=table):
                    run = self.run_of(held, label)
                    run.tag(MERGED, label, {**held, table: 60917})
                    self.assertEqual([False], self.verdicts(run))
                    self.assertNotIn("60917", saved(run))

    def test_a_table_that_the_verify_result_leaves_out_or_nessie_does_not_hold_fails_the_case(self) -> None:
        held = {table: 3 for table in CASES_SNAPSHOT_TABLES}
        first = CASES_SNAPSHOT_TABLES[0]
        for name, reported, nessie_holds in (
            ("a table left out", {key: value for key, value in held.items() if key != first}, held),
            ("an eighth table", {**held, "silver.other": 5}, held),
            ("a null", {**held, first: None}, held),
            ("a Boolean", {**held, first: True}, held),
            ("a table that Nessie does not hold", dict(held), {key: value for key, value in held.items() if key != first}),
        ):
            with self.subTest(name):
                run = self.run_of(nessie_holds, "full")
                run.tag(MERGED, "full", reported)
                self.assertEqual([False], self.verdicts(run))


class SecondReadFails(unittest.TestCase):
    """The control of the signals and hypotension runners after a failed second read of the snapshot IDs, and after one that agrees."""

    SNAPSHOTS = {"numeric_observations": 60917, "waveform_seconds": 77123}

    def signals_run(self, module: ModuleType, nessie: Any) -> Any:
        record = run_minimal.MinimalRecord(feature="test", slug="silver_signals", rerun="none", sources=(Path(str(module.__file__)),))
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="second_read_"))), "0a1b2c3d")
        return module.Run(FakeStack(module, {}), nessie, record, registry, {})

    def test_the_signals_control_records_the_flag_saves_nothing_and_returns_nothing(self) -> None:
        module = runner("silver_signals")
        catalog = Catalog("b", accept.HEAD, accept.HEAD, accept.WRITE_HASH, accept.SOURCES, dict(self.SNAPSHOTS))
        document = accept.written(snapshots=dict(self.SNAPSHOTS))
        run = self.signals_run(module, FakeNessie())
        run.silver = lambda mode, branch, base=None: done_for(module, document, catalog)
        run.table_snapshot = lambda branch, table: None
        self.assertEqual({}, run.control())
        for marker in MARKERS:
            self.assertNotIn(marker, json.dumps(asdict(run.record)))
        self.assertNotIn("None", " ".join(item.observed for item in run.record.observations))
        self.assertFalse(all(item.passed for item in run.record.observations))

    def test_the_hypotension_control_records_the_flag_saves_nothing_and_returns_nothing(self) -> None:
        module = runner("silver_hypotension")
        snapshots = {"art_mbp_1s": 60917, "hypotension_events": 77123}
        catalog = Catalog("b", accept.HEAD, accept.HEAD, accept.WRITE_HASH, accept.HYPO_SOURCES, dict(snapshots))
        document = accept.hypotension(snapshots=dict(snapshots))
        record = run_minimal.MinimalRecord(feature="test", slug="silver_hypotension", rerun="none", sources=(Path(str(module.__file__)),))
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="second_read_"))), "0a1b2c3d")
        run = module.Run(FakeStack(module, {}), FakeNessie(), record, registry, {}, [])
        bind_build_pair(run, module, document, catalog)
        run.table_snapshot = lambda branch, table: None
        self.assertEqual({}, run.control())
        for marker in MARKERS:
            self.assertNotIn(marker, json.dumps(asdict(run.record)))
        self.assertNotIn("None", " ".join(item.observed for item in run.record.observations))
        self.assertFalse(all(item.passed for item in run.record.observations))

    def test_a_second_read_that_agrees_passes_the_control_and_keeps_no_id_in_the_record(self) -> None:
        module = runner("silver_signals")
        catalog = Catalog("b", accept.HEAD, accept.HEAD, accept.WRITE_HASH, accept.SOURCES, dict(self.SNAPSHOTS))
        document = accept.written(snapshots=dict(self.SNAPSHOTS))
        held = {f"silver.{name}": value for name, value in self.SNAPSHOTS.items()} | {f"bronze.{name}": value for name, value in accept.SOURCES.items()}
        run = self.signals_run(module, FakeNessie(held))
        run.silver = lambda mode, branch, base=None: done_for(module, document, catalog)
        run.extra_key_fails = lambda done: None
        run.name = lambda base: "signals_x_1"
        run.nessie.heads.update({run.trunk: accept.HEAD, "signals_x_1": accept.WRITE_HASH})
        self.assertNotEqual({}, run.control())
        self.assertEqual({"numeric_observations": 60917, "waveform_seconds": 77123}, run.built_snapshots)
        kept = json.dumps(asdict(run.record))
        for value in ("60917", "77123", accept.WRITE_HASH, accept.HEAD, "signals_x_1"):
            self.assertNotIn(value, kept)
        written = run_minimal.literals_of(run.record.sources)
        self.assertEqual([], [item.case for item in run.record.observations if not {item.case, item.expected} <= written])


class StandInFlagFields(unittest.TestCase):
    """A stand-in that answers a value that is not ``True`` in a flag field: the observation holds whether it is ``True`` and never the value."""

    def test_the_cases_independent_read_records_true_or_false_for_each_expected_flag(self) -> None:
        module = runner("silver_cases")
        flags_case = (
            "some_case_sampled",
            "every_sampled_case_found",
            "no_cell_wrong",
            "sealed_outcome_equal",
            "one_row_for_each_case",
            "no_null_subjectid",
            "every_case_has_a_split_row",
            "never_feature_property_equal",
            "columns_equal",
            "types_equal",
        )
        answer = {"cases": dict.fromkeys(flags_case, "SECRET_4417"), "lab": {"rows_as_expected": 4417, "types_equal": "SECRET_4417"}}
        run = module.Run.__new__(module.Run)
        run.record = minimal_record(module)
        run.known = SimpleNamespace(lab_development_collapsed=1, lab_development_rows=2)
        run.stack = SimpleNamespace(write_spec=lambda spec: None, stand_in=lambda mode, branch, **keywords: (0, answer, "", 3.0))
        run.independent_read({"branch": "b"})
        self.assertEqual(2, len(run.record.observations))
        self.assertFalse(any(item.passed for item in run.record.observations))
        for item in run.record.observations:
            self.assertIn("types equal: False", item.observed)
            self.assertNotIn("True", item.observed)
        for marker in MARKERS:
            self.assertNotIn(marker, saved(run))

    def test_the_split_independent_read_records_true_or_false_for_each_expected_flag(self) -> None:
        module = runner("silver_patient_split")
        flags = ("patients_as_expected", "counts_as_expected", "none_in_two_sets", "none_off_rule", "development_in_place", "test_in_place")
        answer = dict.fromkeys(flags, "SECRET_4417")
        run = module.Run.__new__(module.Run)
        run.record = run_minimal.MinimalRecord(feature="test", slug="silver_patient_split", rerun="none", sources=(Path(module.__file__ or ""),))
        run.candidates, run.expected_sets = [], {}
        run.stack = SimpleNamespace(write_spec=lambda spec: None, stand_in=lambda mode, branch, **keywords: (0, answer, "b", 3.0))
        run.independent_read({"branch": "b"})
        self.assertEqual(1, len(run.record.observations))
        self.assertFalse(run.record.observations[0].passed)
        self.assertEqual(6, run.record.observations[0].observed.count("False"))
        self.assertNotIn("True", run.record.observations[0].observed)
        self.assertFalse(run_minimal.form_problem(run.record))
        for marker in MARKERS:
            self.assertNotIn(marker, json.dumps(asdict(run.record)))


class LimitsText(unittest.TestCase):
    """The limits that a runner saves say nothing that its record does not do."""

    def test_the_hypotension_limits_do_not_say_that_the_expected_event_list_is_saved(self) -> None:
        source = (E2E / "silver_hypotension.py").read_text() if (E2E / "silver_hypotension.py").is_file() else ""
        if not source:
            raise unittest.SkipTest("the untracked runners are not on this machine")
        self.assertNotIn("kept in the record", source)
        self.assertIn("never the list", source)


class DryRun(unittest.TestCase):
    """The dry run of the Silver cases runner passes its observations through the sealed helper with the answers of a dry stack: no error."""

    def test_the_dry_run_plans_the_reference_names_and_no_name_twice(self) -> None:
        module = runner("silver_cases")
        with mock.patch.object(module, "read_candidates", side_effect=AssertionError("the dry plan reads the list")):
            names = module.planned_reference_names(read_candidates(CANDIDATES_FILE))
        self.assertIsInstance(names, list)
        self.assertEqual(len(names), len(set(names)))

    def test_the_expected_facts_of_the_container_are_flags_whatever_the_container_answers(self) -> None:
        module = runner("silver_cases")
        answer = {
            "cases_as_expected": "SECRET_4417",
            "patients_as_expected": 4417,
            "counts_as_frozen": None,
            "lab_total_ok": "SECRET_4417",
            "development_cases": 5,
            "measure": [],
            "cutoffs": [],
            "lab_development_rows": 1,
            "lab_development_collapsed": 1,
        }
        stack = SimpleNamespace(write_spec=lambda spec: None, stand_in=lambda mode, branch: (0, answer, "", 1.0))
        expected = module.Expected.from_container(stack, "b")
        self.assertEqual(
            (False, False, False, False),
            (expected.cases_as_expected, expected.patients_as_expected, expected.counts_as_frozen, expected.lab_total_is_published),
        )


if __name__ == "__main__":
    unittest.main()
