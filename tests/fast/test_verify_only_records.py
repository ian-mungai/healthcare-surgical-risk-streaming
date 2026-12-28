"""A runner records or prints no value of a job's reply that it cannot verify as development-only: a comparison records a flag that says whether it held, never
the numbers that it compared.

The runners stay untracked, so each test skips when its runner is not on this machine. Each reply is a stand-in that holds a made-up number in every place
where a count or a value could be, and no record, saved fact or printed line may hold it. No Docker runs.

Failure modes covered here:

- The reconciliation runner recorded the key counts and the disposition counts of the job and of the independent read.
- The reconciliation runner saved the job's whole per-table result, counts included, in the record's environment.
- The labels runner recorded the names of the result's dictionaries, the number of its statistics and of the rows it read, and a stored value.
- The labels runner saved the snapshot map and the branch hash of the job's result without a read of Nessie that confirms them.
"""

from __future__ import annotations

import contextlib
import io
import json
import unittest
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from tests.e2e.run_record import ROOT, Record
from tests.fast import run_minimal
from tests.fast.runner_import import import_runner

MARKER = 763846271
HEAD, OTHER = "a" * 64, "b" * 64


def present(name: str) -> bool:
    return (ROOT / "tests" / "e2e" / f"{name}.py").is_file()


def fresh() -> Record:
    return Record(feature="test", slug="test", rerun="none")


def bare(module: Any, **values: Any) -> Any:
    run = module.Run.__new__(module.Run)
    run.record, run.facts, run.trunk = fresh(), {}, "trunk"
    vars(run).update(values)
    return run


def kept(run: Any) -> str:
    return json.dumps(asdict(run.record), default=str) + json.dumps(run.facts, default=str)


def reconcile_record(module: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug="silver_reconcile", rerun="none", sources=(Path(str(module.__file__)),))


@unittest.skipUnless(present("silver_reconcile"), "the temporary runner is not in this checkout")
class Reconciliation(unittest.TestCase):
    def reconciled(self, count: int) -> dict[str, Any]:
        keyed = {"bronze_keys": count, "matched_keys": count, "held_out_clean": True}
        causes = dict.fromkeys(import_runner("silver_reconcile").CAUSE_NAMES, 0)
        return {
            "numeric_observations": {**keyed, "dispositions": {**causes, "valid": count, "duplicate": 1, "unrecorded": 0}},
            "waveform_seconds": {**keyed, "dispositions": {**causes, "valid": count, "unrecorded": 0}},
            "cases": dict(keyed),
            "lab_results": {**keyed, "dispositions": {"kept": count, "collapsed_copy": 1, "unrecorded": 0}},
        }

    def test_the_comparison_with_the_independent_read_records_flags_and_no_count(self) -> None:
        module = import_runner("silver_reconcile")
        for label, count, other in (("equal", MARKER, MARKER), ("different", MARKER, MARKER + 1)):
            with self.subTest(label):
                dump = {
                    "numeric": {"bronze": other, "duplicates": 1, "kept": other, "causes": {"valid": other}},
                    "waveform": {"bronze": other, "kept": other, "causes": {"valid": other}},
                    "cases": {"bronze": other, "silver": other},
                    "lab": {"bronze": other, "groups": other, "collapsed": 1},
                    "held_out_exists": dict.fromkeys(("numeric", "waveform", "cases", "lab"), True),
                }
                run = bare(module, stand=lambda *_, dump=dump: (0, dump, "", 1.0))
                run.record = reconcile_record(module)
                run.independent({"reconciled": self.reconciled(count)})
                self.assertEqual(label == "equal", run.record.observations[0].passed, run.record.observations[0].observed)
                self.assertNotIn(str(MARKER)[:-1], kept(run))
                self.assertIn(f"numeric keys equal: {label == 'equal'}", run.record.observations[0].observed)

    def test_the_verify_on_the_trunk_saves_no_count_of_the_result(self) -> None:
        module = import_runner("silver_reconcile")
        snapshots = {f"table_{number}": number for number in range(10)}
        result = {
            "outcome": "verified",
            "diagnostics": [],
            "reconciled": {name: {**value, "bronze_keys": MARKER} for name, value in self.reconciled(MARKER).items()},
            "joins": {},
            "branch_hash": HEAD,
            "snapshots": snapshots,
        }
        run = bare(
            module,
            verify=lambda *_: (0, result, "", 1.0),
            head=lambda *_: HEAD,
            nessie=SimpleNamespace(entries=lambda *_: []),
            stack=SimpleNamespace(spark_containers=lambda: []),
            catalog_of=lambda *_: (HEAD, snapshots),
        )
        run.record = reconcile_record(module)
        run.control()
        # The record keeps whether each check held, never an ID that the run compared.
        self.assertEqual(2, len(run.record.observations))
        self.assertNotIn(str(MARKER), kept(run))
        self.assertNotIn(HEAD, kept(run))


def labels_record(module: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug="silver_labels", rerun="none", sources=(Path(str(module.__file__)),))


@unittest.skipUnless(present("silver_labels"), "the temporary runner is not in this checkout")
class Labels(unittest.TestCase):
    def build_result(self, branch: str) -> dict[str, Any]:
        return {
            "job": "silver_labels",
            "mode": "build",
            "branch": branch,
            "checked_hash": OTHER,
            "write_hash": str(MARKER),
            "branch_hash": str(MARKER),
            "passed": {str(MARKER): True},
            "snapshots": {str(MARKER): MARKER},
            "checks_run": [str(MARKER)] * 3,
            "icu_measure": [{"statistic": str(MARKER), "value": MARKER}],
            str(MARKER): MARKER,
        }

    def test_the_first_build_records_flags_and_saves_no_value_that_nessie_does_not_confirm(self) -> None:
        module = import_runner("silver_labels")
        call = SimpleNamespace(code=0, seconds=1.0, present=True, document=self.build_result("labels_x1"))
        run = bare(module, build=lambda *_, **__: (call, "labels_x1"), head=lambda _: HEAD, written_since=lambda *_: [str(MARKER)])
        run.record = labels_record(module)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual({}, run.first_build())
        self.assertNotIn(str(MARKER), kept(run))
        self.assertEqual("labels_x1", run.label_branch)

    def test_the_independent_read_records_flags_and_no_count_and_no_stored_value(self) -> None:
        module = import_runner("silver_labels")
        development = module.development_ids()
        rows = {str(case): {"label": str(MARKER), "eligibility_reason": str(MARKER), "eligible": MARKER, "icu_days": MARKER} for case in development}
        replies = {"dump": {"kidney": {**rows, str(MARKER): {}}, "icu": rows}, "held_flag": {"match": False}}
        stack = SimpleNamespace(write_spec=lambda _: None, stand_in=lambda mode, *_, **__: (0, replies[mode], "", 1.0))
        run = bare(module, stack=stack, development=development, held_out=module.held_out_ids())
        run.record, run.label_branch = labels_record(module), "labels_x1"
        run.independent_read()
        self.assertEqual(3, len(run.record.observations))
        self.assertNotIn(str(MARKER), kept(run))


if __name__ == "__main__":
    unittest.main()
