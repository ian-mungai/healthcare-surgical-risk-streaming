"""The tag of a streaming run: it is recorded in the run's registry before it is asked for, it is the run's to delete only at the hash that Nessie answered to
its creation, and the record holds only whether the values agree.

The runners are untracked, so the tests run only where they are on disk. Nothing starts: stand-ins answer every Nessie call.

Failure modes covered here:

- The snapshots are verified by the branch that made them and not by the tag, so a tag that points somewhere else is not noticed.
- A tag that the server already held (the creation answers 409) is taken as the run's own, so the cleaner deletes a reference that another run or a person made,
  or a creation with no clear answer (a server error, a deadline, an interrupt) is taken as confirmed.
- The record keeps the tag, the branch's hash or a snapshot ID.
"""

from __future__ import annotations

import dataclasses
import json
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

from scripts.stack.nessie import NessieConflict, NessieError, Reference
from tests.fast import run_minimal, run_registry
from tests.fast.runner_import import import_runner

ROOT = Path(__file__).resolve().parents[2]
RUNNERS = (ROOT / "tests" / "e2e" / "stream_features.py",)
SUFFIX = "0123abcd"
TAG = f"stream_features_{SUFFIX}"
HASH_A, HASH_B = "a" * 64, "b" * 64
# Snapshot IDs that stand for values of the lake, built while the test runs so that no constant of a source holds them.
SNAPSHOTS = [int("".join(("763846", "271"))), int("".join(("518273", "940")))]


class FakeNessie:
    """References by name. Any call that lists them is a failure of the code under test."""

    def __init__(self, references: dict[str, Reference]) -> None:
        self.references = dict(references)
        self.deleted: list[tuple[str, str, str | None]] = []

    def request(self, *arguments: Any, **options: Any) -> Any:
        raise AssertionError("the server's references were listed")

    def reference(self, name: str) -> Reference:
        if name not in self.references:
            raise NessieError("not found", status=404, error_code="REFERENCE_NOT_FOUND")
        return self.references[name]

    def delete_reference(self, name: str, hash_value: str, kind: str | None = None) -> None:
        self.deleted.append((name, hash_value, kind))
        self.references.pop(name, None)

    def create_tag(self, name: str, hash_value: str, from_name: str = "main") -> Reference:
        self.references[name] = Reference("TAG", name, hash_value)
        return self.references[name]


@unittest.skipUnless(all(path.is_file() for path in RUNNERS), "the temporary runners are not in this checkout")
class TagAndSnapshots(unittest.TestCase):
    def setUp(self) -> None:
        self.features: ModuleType = import_runner("stream_features")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="tag_run_")))
        self.registry = run_registry.Registry(folder, SUFFIX)
        record = run_minimal.MinimalRecord(feature="test", slug="stream_features", rerun="none", sources=(Path(str(self.features.__file__)),))
        self.read: list[str] = []
        self.stack = SimpleNamespace(token=SUFFIX, registry=self.registry, references={}, record=record, lake=self.through_tag)
        self.shown = self.lake()

    def lake(self) -> dict[str, Any]:
        return {name: {"rows": [1], "snapshots": list(SNAPSHOTS)} for name in ("features", "decisions", "ledgers", "errors")}

    def through_tag(self, name: str) -> dict[str, Any]:
        self.read.append(name)
        return self.shown

    def tag(self, nessie: Any) -> None:
        self.features.tag_run(self.stack, nessie, "b", self.lake())

    def entry(self) -> run_registry.Entry:
        (found,) = self.registry.entries("tag")
        return found

    def deletes(self, nessie: Any) -> bool:
        """Whether the shared cleaner deletes the run's tag now."""
        return run_registry.Cleaner(self.registry, lambda _: (1, ""), nessie=nessie).remove(self.entry())

    def never_deleted(self, nessie: FakeNessie) -> None:
        """The tag is on the registry with no confirmed hash, and the cleaner sends no deletion of the tag that the server holds."""
        nessie.references.setdefault(TAG, Reference("TAG", TAG, HASH_A))
        self.assertIsNone(self.registry.hash_of(self.entry()))
        self.assertFalse(self.deletes(nessie))
        self.assertEqual([], nessie.deleted)

    def test_the_snapshots_are_read_again_through_the_tag_and_the_record_keeps_no_tag_hash_or_snapshot_id(self) -> None:
        self.tag(FakeNessie({"b": Reference("BRANCH", "b", HASH_A)}))
        self.assertEqual([TAG], self.read)
        record = self.stack.record
        self.assertTrue(all(item.passed for item in record.observations), [item.observed for item in record.observations])
        kept = json.dumps(dataclasses.asdict(record))
        for value in (TAG, HASH_A, str(SNAPSHOTS[0]), str(SNAPSHOTS[1])):
            self.assertNotIn(value, kept)

    def test_a_tag_that_shows_other_snapshots_fails_the_check(self) -> None:
        self.shown["features"]["snapshots"] = [99]
        self.tag(FakeNessie({"b": Reference("BRANCH", "b", HASH_A)}))
        self.assertFalse(all(item.passed for item in self.stack.record.observations))

    def test_the_tag_is_registered_before_the_create_request_is_sent(self) -> None:
        held: list[list[str]] = []
        nessie = FakeNessie({"b": Reference("BRANCH", "b", HASH_A)})
        create = nessie.create_tag

        def watched(name: str, hash_value: str, from_name: str = "main") -> Reference:
            held.append([entry.name for entry in self.registry.entries("tag")])
            return create(name, hash_value, from_name)

        nessie.create_tag = watched  # type: ignore[method-assign]
        self.tag(nessie)
        self.assertEqual([[TAG]], held)

    def test_a_confirmed_tag_is_deleted_at_the_hash_that_the_creation_answered_and_only_there(self) -> None:
        nessie = FakeNessie({"b": Reference("BRANCH", "b", HASH_A)})
        self.tag(nessie)
        self.assertEqual(HASH_A, self.registry.hash_of(self.entry()))
        nessie.references[TAG] = Reference("TAG", TAG, HASH_B)
        self.assertFalse(self.deletes(nessie))
        nessie.references[TAG] = Reference("TAG", TAG, HASH_A)
        self.assertTrue(self.deletes(nessie))
        self.assertEqual([(TAG, HASH_A, "TAG")], nessie.deleted)

    def test_an_interrupt_during_the_create_request_leaves_a_tag_that_is_never_deleted(self) -> None:
        for number, interrupt in enumerate((KeyboardInterrupt(), SystemExit(1), GeneratorExit())):
            with self.subTest(interrupt=type(interrupt).__name__):
                if number:
                    self.setUp()
                nessie = FakeNessie({"b": Reference("BRANCH", "b", HASH_A)})

                def cut(name: str, hash_value: str, from_name: str = "main", interrupt: BaseException = interrupt) -> Reference:
                    raise interrupt

                nessie.create_tag = cut  # type: ignore[method-assign]
                with self.assertRaises(type(interrupt)):
                    self.tag(nessie)
                self.never_deleted(nessie)

    def test_a_tag_that_exists_already_is_not_the_runs_and_is_never_deleted(self) -> None:
        nessie = FakeNessie({"b": Reference("BRANCH", "b", HASH_A), TAG: Reference("TAG", TAG, HASH_B)})

        def conflict(name: str, hash_value: str, from_name: str = "main") -> Reference:
            raise NessieConflict("exists", status=409)

        nessie.create_tag = conflict  # type: ignore[method-assign]
        with self.assertRaisesRegex(self.features.Blocked, "not this run's"):
            self.tag(nessie)
        self.never_deleted(nessie)

    def test_a_creation_with_no_clear_answer_or_a_refused_one_confirms_nothing(self) -> None:
        failures = (NessieError("down", status=503), NessieError("no answer"), TimeoutError("slow"), OSError("reset"), NessieError("bad name", status=400))
        for number, failure in enumerate(failures):
            with self.subTest(failure=failure):
                if number:
                    self.setUp()
                nessie = FakeNessie({"b": Reference("BRANCH", "b", HASH_A)})

                def unclear(name: str, hash_value: str, from_name: str = "main", failure: Exception = failure) -> Reference:
                    raise failure

                nessie.create_tag = unclear  # type: ignore[method-assign]
                with self.assertRaises(self.features.Blocked):
                    self.tag(nessie)
                self.never_deleted(nessie)

    def test_the_mismatches_name_each_table(self) -> None:
        other = self.lake()
        other["ledgers"]["snapshots"] = []
        self.assertEqual([f"ledgers: the tag shows [] and the branch showed {SNAPSHOTS}"], self.features.snapshot_mismatches(self.lake(), other))
        self.assertEqual([], self.features.snapshot_mismatches(self.lake(), self.lake()))


if __name__ == "__main__":
    unittest.main()
