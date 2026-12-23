"""A runner saves a hash or a snapshot ID that a job reported only when Nessie confirms it.

The runners are untracked, so each test skips when its runner is not on this machine. No Docker or Spark runs here: the stack and Nessie are stand-ins.

Failure modes covered here:

- A runner finds that Nessie disagrees with a snapshot ID that a job reported (a well-formed ID, another number) and still saves the ID in the facts that go to
  the record, as if it were confirmed. A failed check records its observation and the facts stay as they were; the call returns nothing, so no later case runs
  on a result that was not confirmed.
- The same for a branch hash, a base hash, a checked hash and a write hash that are well-formed (64 hexadecimal characters) and are not the ones that the
  catalog holds, and for the source snapshot ID of the loaded table.
- A runner keeps a claimed hash after the history check of the commits fails.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

from scripts.stack.nessie import NessieError
from tests.fast import run_minimal, run_registry
from tests.fast import test_outcome_acceptance as accept
from tests.fast.runner_import import import_runner

E2E = Path(__file__).resolve().parents[1] / "e2e"
BASE, HEAD, OTHER, CHECKED = "a" * 64, "b" * 64, "c" * 64, "e" * 64
WRONG_HASH = "f" * 64
MERGED = "d" * 64


def runner(name: str) -> ModuleType:
    return import_runner(name)


class FakeNessie:
    def __init__(self, heads: dict[str, str], snapshots: dict[str, int], entries: list[str], log: dict[str, Any] | None = None) -> None:
        self.heads, self.snapshots, self.table_names, self.log = heads, snapshots, entries, log or {}

    def reference(self, name: str) -> Any:
        return SimpleNamespace(hash=self.heads.get(name.split("@")[0], OTHER), kind="TAG" if "run" in name else "BRANCH")

    def entries(self, name: str) -> list[str]:
        return self.table_names

    def create_branch(self, name: str, base: str) -> None:
        return None

    def create_tag(self, name: str, hash_value: str, base: str) -> None:
        return None

    def merge(self, source: str, target: str, expected: str, message: str, source_hash: str | None = None) -> str:
        return MERGED

    def request(self, method: str, path: str, query: dict[str, str] | None = None) -> dict[str, Any]:
        if path.endswith("/history"):
            return self.log
        table = path.rsplit("/contents/", 1)[-1]
        return {"content": {"snapshotId": self.snapshots[table]}} if table in self.snapshots else {}

    def pinned(self, name: str) -> Any:
        return self.reference(name)

    def content(self, at: Any, table: str) -> dict[str, Any]:
        return {"snapshotId": self.snapshots[table]} if table in self.snapshots else {}


def saved(facts: dict[str, Any]) -> str:
    return json.dumps(facts, sort_keys=True, default=str)


class BronzeFacts(unittest.TestCase):
    """``control_write`` of the Bronze clinical and laboratory runner."""

    SNAPSHOTS = {"raw_records.clinical_data": 7, "raw_records.lab_data": 7, "bronze.clinical_cases": 9, "bronze.lab_results": 9}

    def build(self, snapshots: dict[str, int] | None = None, branch_hash: str = HEAD, **changes: Any) -> tuple[Any, dict[str, Any]]:
        module = runner("bronze_clinical_lab")
        _, document = accept.bronze_run("write")
        document["branch_hash"], document["source_hash"] = branch_hash, BASE
        for table in document["tables"].values():
            table["source_snapshot_id"], table["bronze_snapshot_id"] = 7, 9
        document.update(changes)
        heads = {"main": BASE, "bronze_a": HEAD}
        nessie = FakeNessie(heads, {**self.SNAPSHOTS, **(snapshots or {})}, ["bronze.clinical_cases", "bronze.lab_results"])
        stack = SimpleNamespace(job=lambda command, branch, merged, **keywords: (0, document, 4.0, "bronze_a"))
        source = SimpleNamespace(scope="development", repeated_groups_as_published=True)
        record = run_minimal.MinimalRecord(feature="test", slug="bronze_clinical_lab", rerun="none", sources=(Path(str(module.__file__)),))
        run = module.Run(stack, nessie, source, record, SimpleNamespace(run="x"))
        run.name = lambda base: "bronze_a"
        return run, document

    def test_a_write_that_nessie_confirms_gives_the_build_and_keeps_no_hash_or_snapshot_id(self) -> None:
        run, document = self.build()
        result = run.control_write(BASE, BASE)
        self.assertEqual({"branch": "bronze_a", "result": document}, result)
        self.assertTrue(all(item.passed for item in run.record.observations), [item.observed for item in run.record.observations])
        kept = saved({"observations": [asdict(item) for item in run.record.observations]})
        for value in (BASE, HEAD, "bronze_a"):
            self.assertNotIn(value, kept)

    def test_a_well_formed_snapshot_id_or_hash_that_nessie_does_not_hold_gives_no_build(self) -> None:
        plants = {
            "another Bronze snapshot ID for the clinical table": ({"bronze.clinical_cases": 10}, HEAD),
            "another Bronze snapshot ID for the laboratory table": ({"bronze.lab_results": 10}, HEAD),
            "another source snapshot ID for the clinical table": ({"raw_records.clinical_data": 8}, HEAD),
            "another source snapshot ID for the laboratory table": ({"raw_records.lab_data": 8}, HEAD),
            "another branch hash": ({}, WRONG_HASH),
        }
        for name, (snapshots, branch_hash) in plants.items():
            with self.subTest(name):
                run, _ = self.build(snapshots, branch_hash)
                self.assertEqual({}, run.control_write(BASE, BASE))
                self.assertFalse(all(item.passed for item in run.record.observations))

    def test_a_merged_hash_that_main_does_not_hold_gives_no_build(self) -> None:
        run, _ = self.build()
        self.assertEqual({}, run.control_write(BASE, WRONG_HASH))


class MergeAndTagFacts(unittest.TestCase):
    """The merge hash and the tag are saved only when the check of the tag, or of the rebuild after the merge, passed."""

    def test_the_tag_of_the_signals_runner_passes_only_when_it_points_at_the_merged_hash(self) -> None:
        module = runner("silver_signals")
        for tag_hash, holds in ((MERGED, True), (WRONG_HASH, False)):
            with self.subTest(tag_hash=tag_hash[:2]):
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="signals_tag_"))), "0a1b2c3d")
                tag = "run-sig-0a1b2c3d"
                nessie = FakeNessie({tag: tag_hash, "again_0a1b2c3d_1": BASE, "b": HEAD}, {}, ["silver.numeric_observations", "silver.waveform_seconds"])
                record = run_minimal.MinimalRecord(feature="test", slug="silver_signals", rerun="none", sources=(Path(str(module.__file__)),))
                run = module.Run(SimpleNamespace(), nessie, record, registry, {})
                run.silver = lambda mode, branch, base=None: SimpleNamespace(
                    keep=lambda: SimpleNamespace(ok=False, result={}, reason="the exit code is not the expected one"), code=1, seconds=1.0
                )
                run.merge_tag_rebuild({"branch": "b", "branch_hash": HEAD})
                (tagged,) = [item for item in record.observations if item.case == "merge and tag"]
                self.assertIs(holds, tagged.passed)
                self.assertIn(("tag", tag), [(entry.kind, entry.name) for entry in registry.entries("tag")])
                written = run_minimal.literals_of(record.sources)
                self.assertEqual([], [item.case for item in record.observations if not {item.case, item.expected} <= written])


REFUSALS = (
    ("refused: a hash that is not in main", 1, "source_hash_not_in_history"),
    ("refused: a hash that exists only on an unmerged branch", 1, "source_hash_not_in_history"),
    ("refused: a hash of another branch's commit", 1, "source_hash_not_in_history"),
    ("refused: a malformed hash", 2, "settings"),
    ("refused: a hash from before the loaded tables existed", 2, "source_table_missing"),
)


class BronzeRefusalReads(unittest.TestCase):
    """The refusal cases of the Bronze clinical and laboratory runner: "no branch created" passes only on Nessie's own answer that it holds no reference of
    the name; a read of the name that failed is no such answer."""

    def refusals(self, absent: Callable[[str], Exception]) -> dict[str, bool]:
        """The refusal cases' outcomes when each job refuses as its case wants and Nessie answers a read of each refused name with ``absent``."""
        module = runner("bronze_clinical_lab")
        answers = [(code, {"diagnostics": [{"code": wanted}]}, 1.0) for _, code, wanted in REFUSALS] + [(2, {}, 1.0), (124, {}, 6.0)]
        jobs = iter(answers)

        def job(command: str, branch: str, source_hash: str, *_: Any, **__: Any) -> tuple[int, dict[str, Any], float, str]:
            code, document, seconds = next(jobs)
            return code, document, seconds, branch

        def reference(name: str) -> Any:
            if name == "main" or name.startswith("unmerged_"):
                return SimpleNamespace(hash=BASE)
            raise absent(name)

        nessie = SimpleNamespace(reference=reference, entries=lambda name: ["raw_records.clinical_data"], create_branch=lambda name, base: None)
        stack = SimpleNamespace(job=job, edit=lambda branch, statements: (0, True), claim=lambda branch: None)
        record = run_minimal.MinimalRecord(feature="test", slug="bronze_clinical_lab", rerun="none", sources=(Path(str(module.__file__)),))
        run = module.Run(stack, nessie, SimpleNamespace(), record, SimpleNamespace(run="0a1b2c3d"))
        run.refusals(BASE, BASE)
        return {item.case: item.passed for item in record.observations}

    def test_no_branch_is_affirmed_only_by_nessie_s_not_found_answer_for_the_name(self) -> None:
        cases = [case for case, _, _ in REFUSALS] + ["refused: an argument that names another base branch"]
        found = self.refusals(lambda name: NessieError("not found", status=404, error_code="REFERENCE_NOT_FOUND"))
        self.assertEqual({case: True for case in cases}, {case: found.get(case) for case in cases})
        for label, error in (
            ("a read that did not complete", lambda name: NessieError("GET failed: connection refused")),
            ("a refusal of another kind", lambda name: NessieError("server error", status=500, error_code="UNKNOWN")),
            ("another not-found code", lambda name: NessieError("not found", status=404, error_code="CONTENT_NOT_FOUND")),
        ):
            found = self.refusals(error)
            for case in cases:
                with self.subTest(read=label, case=case):
                    self.assertFalse(found[case])


if __name__ == "__main__":
    unittest.main()
