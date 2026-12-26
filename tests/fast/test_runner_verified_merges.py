"""Every end-to-end merge that follows a job or a verify that names a hash merges that hash, and only while the branch is still at it.

The runners stay untracked, so each test skips when its runner is not on this machine. Nessie, the stack and the stand-in answers are fakes. No Docker or Spark
runs here.

Failure modes covered here:

- A runner merged ``built["branch_hash"]`` after the verify without reading the branch again (signal profile, Silver labels), so a branch that moved between the
  verify and the merge was merged and the merge case still passed.
- A runner merged whatever hash the branch held when the merge was made, and not the hash that the job's result names: the setup builds and the patient split
  and decoder jobs of the signal profile, Silver reconcile, Gold dimensions, Silver cases, Silver labels, Silver signals and Silver hypotension runners, and the
  writes of the catalog proof and snapshot retention runners.
- A result that names no hash, a hash of another shape, or a job that exited non-zero still gave a merged trunk.
- The Gold, Silver signals and pressure series setups merged the decoder job's branch on an exit of 0 whose reply said that a check had failed, or that the
  checks ran at another hash than the branch's.
- They merged it on a reply whose passing checks were not the plan's: a planned check left out, one repeated, one that the plan does not hold or one under
  another guard.

A branch of stand-in steps, whose results name no hash, is not covered: there is no named hash for such a merge.
"""

from __future__ import annotations

import contextlib
import csv
import json
import shutil
import sys
import tempfile
import unittest
import weakref
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.process import run_command
from spark.bronze.checks import CheckResult, plan, result_document, verdict
from tests.e2e.run_record import Record
from tests.fast import proven_gate, run_minimal, run_registry
from tests.fast.runner_import import import_runner

VERIFIED, MOVED, BASE, MERGED = "b" * 64, "c" * 64, "a" * 64, "d" * 64
# The error output of a catalog proof job that wrote its branch: its created row, then the row of its exit 0, which closes it.
CLOSED = results.line("catalog_proof_branch_created") + results.line("exited_0")


# The run token of the catalog proof cases: the names of a registry's entries hold it.
RUN_ID = "c0ffee"


def owned(proof: Any, branch: str, document: dict[str, Any]) -> proven_gate.Proven:
    """What a catalog proof job's whole answer for ``branch`` proves: the branch, owned by the run of ``proof`` at the hash that its reply names, only when
    the gate's read of the proof's Nessie finds the branch at that hash (else pending)."""
    return proven_gate.held(proof.nessie, proof.registry, proven_gate.Proven(proven_gate.State.CLAIMED, branch, document["branch_hash"], document))


BRANCH = "p6_prof_branch_x1"
STEPS = ["pin_check", "pin_ok", "first_read"]
UNNAMED: tuple[dict[str, Any], ...] = ({}, {"branch_hash": "not a hash"}, {"branch_hash": None}, {"branch_hash": 7})


class Stop(Exception):
    """Raised by the fake Nessie once it has seen the merge call, so that a test reads the call and nothing after it."""


class Nessie:
    """A Nessie whose references hold the hash that ``heads`` gives, else ``other``. ``stop_at`` raises ``Stop`` after the merge of that branch."""

    def __init__(self, heads: dict[str, str] | None = None, other: str = BASE, stop_at: str | None = None) -> None:
        self.heads, self.other, self.stop_at = heads or {}, other, stop_at
        self.merges: list[dict[str, Any]] = []

    def reference(self, name: str) -> SimpleNamespace:
        return SimpleNamespace(hash=self.heads.get(name, self.other), kind="BRANCH", name=name)

    def create_branch(self, *arguments: Any) -> None:
        return None

    def create_tag(self, name: str, hash_value: str, *_: Any) -> SimpleNamespace:
        return SimpleNamespace(hash=hash_value, name=name, kind="TAG")

    def delete_reference(self, *arguments: Any) -> None:
        return None

    def entries(self, name: str) -> list[str]:
        return []

    def request(self, *arguments: Any, **keywords: Any) -> dict[str, Any]:
        return {}

    def merge(self, branch: str, into: str, expected: str, message: str, source_hash: str | None = None) -> str:
        self.merges.append({"branch": branch, "source_hash": source_hash})
        if self.stop_at in (branch, "*"):
            raise Stop
        return MERGED

    def of(self, branch: str) -> list[str | None]:
        return [item["source_hash"] for item in self.merges if item["branch"] == branch]


def texts(record: Record) -> str:
    return json.dumps([item.observed for item in record.observations], sort_keys=True, default=str)


def fresh() -> Record:
    return Record(feature="test", slug="test", rerun="none")


class Names:
    """A stand-in registry that keeps each entry and confirmed hash of a run whose test names its references without the form of a run's token."""

    # The token that a runner's merge message names.
    run = "x1"

    def __init__(self) -> None:
        self.added: list[str] = []
        self.hashes: dict[str, str] = {}

    def add(self, kind: str, name: str, label: str | None = None) -> SimpleNamespace:
        self.added.append(name)
        return SimpleNamespace(kind=kind, name=name)

    def confirm(self, entry: SimpleNamespace, value: str) -> None:
        self.hashes[entry.name] = value

    def end_creation(self, entry: SimpleNamespace, code: int, *, lost: int | None = None) -> None:
        return None


class RunNames(run_registry.Registry):
    """A run registry of the token ``RUN_ID`` in a folder of its own, with the names that it added and the hashes that it confirmed by name."""

    def __init__(self) -> None:
        folder = tempfile.mkdtemp(prefix="verified_merges_")
        # The folder goes with the registry: a run of these cases leaves none.
        weakref.finalize(self, shutil.rmtree, folder, True)
        super().__init__(Path(folder), RUN_ID)

    @property
    def added(self) -> list[str]:
        return [entry.name for entry in self._entries]

    @property
    def hashes(self) -> dict[str, str]:
        return {entry.name: self._hashes[entry.number] for entry in self._entries if entry.number in self._hashes}


def passed_checks() -> dict[str, Any]:
    """The checks of a decoder reply whose every planned check passed, as the job writes them."""
    return result_document(verdict(plan(), [CheckResult(check, True, 0) for check in plan()]))


def checked_decoder(named: Any, **change: Any) -> dict[str, Any]:
    """A decoder reply whose checks passed at the hash that it names for its branch, with ``change`` put over its top-level fields."""
    return {"branch_hash": named, "checked_hash": named, "passed": True, "checks": passed_checks(), **change}


def checks_with(**change: Any) -> dict[str, Any]:
    return {**passed_checks(), **change}


def unchecked_decoders(named: str) -> dict[str, dict[str, Any]]:
    """Each exit-0 decoder reply that must not be merged: a check that failed at any depth, passing checks that are not the plan's, or checks that did not run
    at the branch's hash."""
    first, *others = passed_checks()["checks"]
    failed_check = {**first, "unexpected": 1, "passed": False}
    named_failure = {key: value for key, value in failed_check.items() if key != "passed"}
    unplanned = {**first, "name": "a check that the plan does not hold"}
    other_guard = {**first, "guard": next(guard for guard in ("key", "structure") if guard != first["guard"])}
    return {
        "the reply did not pass": checked_decoder(named, passed=False),
        "the checks did not pass": checked_decoder(named, checks=checks_with(passed=False)),
        "one check did not pass": checked_decoder(named, checks=checks_with(checks=[failed_check, *others])),
        "a planned check is left out": checked_decoder(named, checks=checks_with(checks=others)),
        "only one planned check ran": checked_decoder(named, checks=checks_with(checks=[first])),
        "a planned check is repeated in the place of another": checked_decoder(named, checks=checks_with(checks=[others[0], *others])),
        "a planned check is repeated beside the plan": checked_decoder(named, checks=checks_with(checks=[first, first, *others])),
        "a check that is not planned is added": checked_decoder(named, checks=checks_with(checks=[first, *others, unplanned])),
        "a check that is not planned takes a planned one's place": checked_decoder(named, checks=checks_with(checks=[unplanned, *others])),
        "a planned check is under another guard": checked_decoder(named, checks=checks_with(checks=[other_guard, *others])),
        "a guard did not hold": checked_decoder(named, checks=checks_with(guards={"key": True, "structure": False})),
        "a guard is missing": checked_decoder(named, checks=checks_with(guards={"key": True})),
        "a check is named as failed": checked_decoder(named, checks=checks_with(failed=[named_failure])),
        "no check ran": checked_decoder(named, checks=checks_with(checks=[])),
        "no checks": checked_decoder(named, checks=None),
        "checked at another hash": checked_decoder(named, checked_hash=MOVED),
        "no checked hash": {key: value for key, value in checked_decoder(named).items() if key != "checked_hash"},
    }


def catalog_record(module: ModuleType) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(
        feature="test", slug="catalog_proof", rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
    )


def bare_run(module: ModuleType, name: str, nessie: Nessie) -> Any:
    """A run object of ``module`` with the names that its merge steps read, built without its constructor."""
    cls = getattr(module, name)
    run = cls.__new__(cls)
    run.record, run.nessie, run.trunk, run.suffix, run.facts, run.made, run.tags, run.counter = fresh(), nessie, "trunk", "x1", {}, [], [], 0
    if name == "Proof":
        # These cases are about what a merge takes. Whose reference a name is, ``test_runner_owned_removal`` tests against a catalog with real names: here
        # each name that a job asks for counts as free.
        run.record, run.registry, run.entries_by_name, run.merged_hash, run.free = catalog_record(module), RunNames(), {}, "", lambda _name: True
        run.record.bind(run.registry)
    return run


def minimal_bare_run(module: ModuleType, nessie: Nessie, slug: str) -> Any:
    """A run of the minimal form with stand-ins for its registry and for the branches that it makes."""
    run = bare_run(module, "Run", nessie)
    run.record = run_minimal.MinimalRecord(
        feature="test", slug=slug, rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
    )
    run.registry, run.entries = Names(), {"trunk": SimpleNamespace(kind="branch", name="trunk")}
    # The run token that the Silver and Gold runners' names and merge messages use.
    run.registry.run = "0a1b2c3d"
    run.name = lambda base: base
    run.fork = lambda base, label: label
    run.retried = lambda *_, **__: None
    run.create = lambda branch, base: branch
    return run


def named_cases() -> list[tuple[str, int, dict[str, Any], str]]:
    """Each way in which a job gives no merge: the label, its exit code, its result and the hash that the branch holds."""
    cases = [("the branch moved", 0, {"branch_hash": VERIFIED}, MOVED), ("a non-zero exit", 1, {"branch_hash": VERIFIED}, VERIFIED)]
    for number, result in enumerate(UNNAMED):
        held = result.get("branch_hash") if isinstance(result.get("branch_hash"), str) else VERIFIED
        cases.append((f"no named hash {number}", 0, result, str(held)))
    return cases


def holding(held: str, read: list[str] | None = None) -> Callable[[str], str]:
    """A read of a branch that holds ``held`` and notes each branch that was read in ``read``."""

    def head(name: str) -> str:
        if read is not None:
            read.append(name)
        return held

    return head


class SharedRule(unittest.TestCase):
    def test_only_a_named_hash_of_the_right_shape_that_the_branch_still_holds_is_merged(self) -> None:
        from tests.fast.named_merge import unmoved_named

        self.assertEqual(VERIFIED, unmoved_named({"branch_hash": VERIFIED}, lambda _: VERIFIED, BRANCH))
        self.assertIsNone(unmoved_named({"branch_hash": VERIFIED}, lambda _: MOVED, BRANCH))
        for result in (*UNNAMED, {"branch_hash": VERIFIED.upper()}, {"branch_hash": VERIFIED + "0"}):
            with self.subTest(result=result):
                self.assertIsNone(unmoved_named(result, holding(str(result.get("branch_hash"))), BRANCH))

    def test_the_branch_is_read_once_and_only_for_a_named_hash(self) -> None:
        from tests.fast.named_merge import unmoved_named

        read: list[str] = []
        unmoved_named({}, holding(VERIFIED, read), BRANCH)
        self.assertEqual([], read)
        unmoved_named({"branch_hash": VERIFIED}, holding(VERIFIED, read), BRANCH)
        self.assertEqual([BRANCH], read)


class ProfileMergeAfterVerify(unittest.TestCase):
    def test_a_branch_that_moved_after_the_verify_fails_the_merge_case_and_nothing_is_merged(self) -> None:
        module = import_runner("signal_profile")
        nessie = Nessie({BRANCH: MOVED})
        run = minimal_bare_run(module, nessie, "signal_profile")
        run.stack, run.kept = SimpleNamespace(), {}
        with contextlib.suppress(AttributeError):
            run.merge_tag_rebuild({"branch": BRANCH, "branch_hash": VERIFIED})
        self.assertEqual([], nessie.merges)
        failed = [item for item in run.record.observations if not item.passed]
        self.assertEqual(1, len(failed), [item.observed for item in run.record.observations])
        self.assertIn("still at the verified hash: False", failed[0].observed)
        self.assertNotIn(MOVED, texts(run.record))


class LabelsMergeAfterVerify(unittest.TestCase):
    def run_of(self, head: str, stop: bool = False) -> tuple[Any, Nessie]:
        module = import_runner("silver_labels")
        nessie = Nessie({"labels": head}, stop_at="labels" if stop else None)
        run = minimal_bare_run(module, nessie, "silver_labels")
        run.label_branch = "labels"
        run.stack = SimpleNamespace()
        return run, nessie

    def test_the_merge_names_the_verified_hash(self) -> None:
        run, nessie = self.run_of(VERIFIED, stop=True)
        with self.assertRaises(Stop):
            run.merge_and_rebuild({}, {"branch_hash": VERIFIED})
        self.assertEqual([VERIFIED], nessie.of("labels"))

    def test_a_branch_that_moved_after_the_verify_fails_the_merge_case_and_nothing_is_merged(self) -> None:
        run, nessie = self.run_of(MOVED)
        with contextlib.suppress(AttributeError):
            run.merge_and_rebuild({}, {"branch_hash": VERIFIED})
        self.assertEqual([], nessie.merges)
        self.assertEqual([False], [item.passed for item in run.record.observations])
        self.assertNotIn(MOVED, texts(run.record))


class ProfileSetupBuild(unittest.TestCase):
    def setup_of(self, result: dict[str, Any], code: int, head: str) -> tuple[Any, Nessie, bool]:
        module = import_runner("signal_profile")
        nessie = Nessie({"silver": head})
        run = minimal_bare_run(module, nessie, "signal_profile")
        run.patients, run.files = {}, {}
        run.name = lambda base: base
        pinned = {"pin_checked": True, "steps": STEPS}
        answers = {
            "bronze": [(0, {"rows": {"numeric": 3, "waveform": 3, "tracks": 3}, "arterial_track_of_the_plant_case": 1}, "", 1.0), (0, {"x": 1}, "", 1.0)],
            "clinical": [
                (0, {**pinned, "rows_as_pinned": True}, "", 1.0),
                (0, {**pinned, "rows_as_pinned": True}, "", 1.0),
                (0, {"patients_as_pinned": True}, "", 1.0),
            ],
        }
        run.publish = lambda label, steps: (True, answers[label])
        run.stack = SimpleNamespace(silver=lambda mode, branch, base=None: (code, result, "", 1.0))
        return run, nessie, run.setup()

    def test_the_setup_build_is_merged_at_the_hash_that_its_result_names(self) -> None:
        run, nessie, done = self.setup_of({"branch_hash": VERIFIED, "mode": "build"}, 0, VERIFIED)
        self.assertTrue(done, [item.observed for item in run.record.observations])
        self.assertEqual([VERIFIED], nessie.of("silver"))

    def test_a_moved_branch_an_unnamed_hash_or_a_failed_build_is_not_merged_and_the_setup_fails(self) -> None:
        for label, code, result, head in named_cases():
            with self.subTest(label):
                run, nessie, done = self.setup_of({"mode": "build", **result}, code, head)
                self.assertFalse(done)
                self.assertEqual([], nessie.merges)
                self.assertNotIn(MOVED, texts(run.record))


class ReconcileSetupBuilds(unittest.TestCase):
    def setup_of(self, builds: list[tuple[int, dict[str, Any]]], head: str) -> tuple[Any, Nessie, bool]:
        module = import_runner("silver_reconcile")
        nessie = Nessie({"silver": head, "cases": head})
        run = minimal_bare_run(module, nessie, "silver_reconcile")
        pinned = {"pin_checked": True, "steps": STEPS}
        answers = {
            "signals": [(0, {"loaded": {"numeric": True, "waveform": True, "tracks": True}, "planted_one": True}, "", 1.0)],
            "clinical": [
                (0, {**pinned, "cases_loaded": True}, "", 1.0),
                (0, {**pinned, "has_rows": True, "held_out_lab_exists": True, "lab_case": module.CASES[0]}, "", 1.0),
                (0, {"split_written": True, "held_patient_in_test": True}, "", 1.0),
            ],
        }
        run.publish = lambda label, modes: (True, answers[label])
        queue = iter(builds)

        def build(branch: str, base: str) -> tuple[int, dict[str, Any], str, float]:
            code, result = next(queue)
            return code, result, "", 1.0

        run.stack = SimpleNamespace(silver_signals=build, silver_cases=build)
        return run, nessie, run.setup()

    def test_each_setup_build_is_merged_at_the_hash_that_its_result_names(self) -> None:
        run, nessie, done = self.setup_of([(0, {"branch_hash": VERIFIED}), (0, {"branch_hash": VERIFIED})], VERIFIED)
        self.assertTrue(done, [item.observed for item in run.record.observations])
        self.assertEqual([VERIFIED, VERIFIED], [item["source_hash"] for item in nessie.merges])

    def test_a_moved_branch_an_unnamed_hash_or_a_failed_build_is_not_merged_and_the_setup_fails(self) -> None:
        for label, code, result, head in named_cases():
            with self.subTest(label):
                run, nessie, done = self.setup_of([(code, {"x": 1, **result}), (0, {"branch_hash": VERIFIED})], head)
                self.assertFalse(done)
                self.assertEqual([], nessie.merges)
                self.assertNotIn(MOVED, texts(run.record))


FLAGS = ("cases_as_expected", "columns_as_expected", "every_column_a_string", "lab_total_ok")
LOADER = dict.fromkeys(FLAGS, True)


def split_result(named: Any) -> dict[str, Any]:
    result: dict[str, Any] = {"base_hash": BASE, "passed": {"patient_split": True}}
    return result if named is None else {**result, "branch_hash": named}


class LabFolder(unittest.TestCase):
    def sources(self) -> tuple[Path, Path]:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="verified_merges_")))
        with open(folder / "lab.csv", "w", newline="", encoding="utf-8-sig") as handle:
            csv.writer(handle).writerow(["caseid", "dt", "name", "result"])
        return folder / "clinical.csv", folder / "lab.csv"


class CasesSplitMerges(LabFolder):
    """The full setup and the sample-sized setup of the Silver cases runner merge the patient split job's branch."""

    def run_of(self, head: str, split: str, stop: str) -> tuple[Any, Nessie, ModuleType]:
        module = import_runner("silver_cases")
        nessie = Nessie({split: head}, stop_at=stop)
        run = minimal_bare_run(module, nessie, "silver_cases")
        run.name = lambda base: base
        run.fork = lambda base, label: label
        run.staged = contextlib.nullcontext
        run.sources = self.sources()
        run.candidates = [SimpleNamespace(case=1, slot="a_development")]
        # A stand-in and the split job answer with the branch that they were asked for, as the stack does.
        run.stack = SimpleNamespace(
            write_spec=lambda *_: None,
            stand_in=lambda mode, branch, **__: (0, LOADER, branch, 0.1),
            split=lambda branch, base, **__: (0, split_result(VERIFIED), branch, 0.1),
            spark_containers=lambda: [],
        )
        return run, nessie, module

    def merged_split(self, head: str, method: str, branch: str) -> list[str | None]:
        run, nessie, module = self.run_of(head, branch, branch)
        expected = SimpleNamespace(cases_as_expected=True, patients_as_expected=True, counts_as_frozen=True, lab_total_is_published=True)
        with mock.patch.object(module.Expected, "from_container", return_value=expected), contextlib.suppress(Exception):
            getattr(run, method)()
        return nessie.of(branch)

    def test_the_split_is_merged_at_the_hash_that_its_result_names_and_not_at_a_moved_head(self) -> None:
        for method, branch in (("setup", "split"), ("sample_sized", "samplesplit")):
            with self.subTest(method=method):
                self.assertEqual([VERIFIED], self.merged_split(VERIFIED, method, branch))
                self.assertEqual([], self.merged_split(MOVED, method, branch))


class GoldSetupBuilds(LabFolder):
    """The Gold setup merges the patient split, the decoder's tables and the Silver cases tables at the hashes that the three jobs name."""

    NAMES = {"split": "1" * 64, "decode": "2" * 64, "silver": "3" * 64}

    def setup_of(
        self, heads: dict[str, str] | None = None, results: dict[str, Any] | None = None, decoder: dict[str, Any] | None = None
    ) -> tuple[Nessie, bool]:
        module = import_runner("gold_dimensions")
        nessie = Nessie({**self.NAMES, **(heads or {})})
        run = bare_run(module, "GoldRun", nessie)
        run.record = run_minimal.MinimalRecord(
            feature="test", slug="gold_dimensions", rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
        )
        run.registry = SimpleNamespace(run="0a1b2c3d", add=lambda *_: None)
        run.name = lambda base: base
        run.staged = contextlib.nullcontext
        run.sources = self.sources()
        named = {**self.NAMES, **(results or {})}
        silver = {"base_hash": BASE, "passed": dict.fromkeys(module.base.TABLE_GROUPS, True), "branch_hash": named["silver"]}
        decode = {"tables": {"tracks": {"rows": 3}}, **checked_decoder(named["decode"]), **(decoder or {})}
        # Each stand-in answers with the branch that it was asked for, as the stack does.
        run.stack = SimpleNamespace(
            write_spec=lambda *_: None,
            stand_in=lambda mode, branch, **__: (0, LOADER, branch, 0.1),
            split=lambda branch, source, **__: (0, split_result(named["split"]), branch, 0.1),
            job=lambda arguments, *_, **__: (0, decode, arguments[arguments.index("--branch") + 1], 0.1),
            silver=lambda mode, branch, **__: (0, silver, branch, 0.1),
            data_directory=run.sources[0].parent,
        )
        return nessie, run.setup()

    def test_each_job_is_merged_at_the_hash_that_its_result_names(self) -> None:
        nessie, done = self.setup_of()
        self.assertTrue(done)
        for branch, named in self.NAMES.items():
            self.assertEqual([named], nessie.of(branch), branch)

    def test_a_branch_that_moved_after_its_job_is_not_merged_and_the_setup_fails(self) -> None:
        for branch in self.NAMES:
            with self.subTest(branch=branch):
                nessie, done = self.setup_of(heads={branch: MOVED})
                self.assertFalse(done)
                self.assertEqual([], nessie.of(branch))

    def test_a_decoder_reply_with_a_failed_check_or_checks_at_another_hash_is_not_merged_and_the_setup_fails(self) -> None:
        for label, reply in unchecked_decoders(self.NAMES["decode"]).items():
            with self.subTest(label):
                nessie, done = self.setup_of(decoder=reply if "checked_hash" in reply else {**reply, "checked_hash": None})
                self.assertEqual((False, []), (done, nessie.of("decode")))

    def test_a_decoder_that_names_no_hash_is_not_merged(self) -> None:
        for named in (None, "not a hash"):
            with self.subTest(named=named):
                nessie, done = self.setup_of(heads={"decode": str(named)}, results={"decode": named})
                self.assertFalse(done)
                self.assertEqual([], nessie.of("decode"))


class DecoderMerges(unittest.TestCase):
    """The Silver signals and Silver hypotension setups merge the decoder job's branch."""

    def merged(self, name: str, head: str, named: Any, reply: dict[str, Any] | None = None) -> list[str | None]:
        module = import_runner(name)
        nessie = Nessie({"decode": head}, stop_at="decode")
        run = minimal_bare_run(module, nessie, name)
        run.name = lambda base: base
        run.empty = "empty"
        result: dict[str, Any] = {"tables": {}, **(reply if reply is not None else {} if named is None else checked_decoder(named))}
        run.stack = SimpleNamespace(job=lambda *_, **__: module.Call(0, result, 1.0, False), data_directory=Path("/nonexistent"))
        run.stand = lambda *_, **__: module.Call(1, {}, 1.0, False)
        with contextlib.suppress(Stop):
            run.setup()
        return nessie.of("decode")

    def test_the_decoder_branch_is_merged_at_the_hash_that_its_result_names_and_not_otherwise(self) -> None:
        for name in ("silver_signals", "silver_hypotension"):
            with self.subTest(runner=name):
                self.assertEqual([VERIFIED], self.merged(name, VERIFIED, VERIFIED))
                self.assertEqual([], self.merged(name, MOVED, VERIFIED))
                self.assertEqual([], self.merged(name, MOVED, None))

    def test_a_decoder_reply_with_a_failed_check_or_checks_at_another_hash_is_not_merged(self) -> None:
        for name in ("silver_signals", "silver_hypotension"):
            for label, reply in unchecked_decoders(VERIFIED).items():
                with self.subTest(runner=name, reply=label):
                    self.assertEqual([], self.merged(name, VERIFIED, VERIFIED, reply))


class LabelsSplitMerge(unittest.TestCase):
    def merged(self, head: str, named: str | None) -> tuple[list[str | None], list[bool]]:
        module = import_runner("silver_labels")
        nessie = Nessie({"split": head})
        run = minimal_bare_run(module, nessie, "silver_labels")
        run.rows, run.development, run.held_out = [], [], []
        answers = {"seed": {"seeded": True}, "split_flag": {"match": True}}
        run.stack = SimpleNamespace(
            write_spec=lambda *_: None,
            stand_in=lambda mode, branch, **_: (0, answers[mode], "", 1.0),
            split=lambda branch, *_: (0, 1.0, named, branch),
        )
        run.setup()
        return nessie.of("split"), [item.passed for item in run.record.observations]

    def test_the_split_is_merged_at_the_hash_that_the_job_named(self) -> None:
        self.assertEqual(([VERIFIED], [True, True]), self.merged(VERIFIED, VERIFIED))

    def test_a_branch_that_moved_or_a_job_that_named_no_hash_is_not_merged_and_the_setup_fails(self) -> None:
        for head, named in ((MOVED, VERIFIED), (VERIFIED, None)):
            with self.subTest(named=named):
                self.assertEqual(([], [True, False]), self.merged(head, named))


class CatalogProofMerges(unittest.TestCase):
    def proof(self, head: str, stop: bool = False) -> tuple[Any, Nessie, ModuleType]:
        module = import_runner("catalog_proof")
        nessie = Nessie({f"proof_{RUN_ID}": head, f"proof_later_{RUN_ID}": head}, stop_at="*" if stop else None)
        proof = bare_run(module, "Proof", nessie)
        proof.merged_hash = "e" * 64
        proof.name = lambda base: f"{base}_{RUN_ID}"
        proof.run_job = lambda branch, *_, **__: (0, owned(proof, branch, {"branch_hash": VERIFIED, "snapshot_id": 2, "rows": 25}), 1.0)
        proof.stack = SimpleNamespace(read_branch=lambda *_: (0, 'BRANCH {"rows_match": true, "snapshot_id": 2}\n', "", 1.0))
        proof.table_snapshot = lambda _: 2
        return proof, nessie, module

    def failed(self, proof: Any) -> list[str]:
        self.assertNotIn(MOVED, texts(proof.record))
        return [item.case for item in proof.record.observations if not item.passed]

    def test_the_first_merge_names_the_hash_that_the_job_reported_and_the_first_write_checked(self) -> None:
        proof, nessie, _ = self.proof(VERIFIED, stop=True)
        with self.assertRaises(Stop):
            proof.merge_and_tag(owned(proof, f"proof_{RUN_ID}", {"branch_hash": VERIFIED, "snapshot_id": 1}))
        self.assertEqual([VERIFIED], nessie.of(f"proof_{RUN_ID}"))

    def test_a_branch_that_moved_before_the_first_merge_fails_the_case_and_the_cases_after_it_do_not_run(self) -> None:
        proof, nessie, module = self.proof(MOVED)
        proof.first_write = lambda: owned(proof, f"proof_{RUN_ID}", {"branch": f"proof_{RUN_ID}", "branch_hash": VERIFIED, "snapshot_id": 1, "rows": 10})
        reached: list[str] = []
        proof.read_at_tag = lambda *_: reached.append("read at the tag")
        for name in ("read_only", "exec_transport", "failed_job", "restart", "limits_and_users", "bounded_failures"):
            setattr(proof, name, lambda *_, name=name: reached.append(name))
        proof.later_write = lambda *_: reached.append("later write")
        proof.stack = SimpleNamespace()
        with mock.patch.object(module, "ports_case", lambda *_: reached.append("ports")):
            module.run_cases(proof, "", None)
        self.assertEqual(([], []), (nessie.merges, reached))
        self.assertEqual(["merge of the verified hash"], self.failed(proof))

    def confirmed_proof(self, heads: dict[str, tuple[str, str]]) -> tuple[Any, Nessie, ModuleType]:
        """A proof whose Nessie answers each reference, once the merge was asked, with the kind and hash that ``heads`` gives, else the verified hash as a
        branch: before the merge every reference is a branch at the verified hash, so a trunk at the merged hash after it moved (``proven_gate.merge``)."""
        proof, nessie, module = self.proof(VERIFIED)
        proof.merged_hash = ""

        def reference(name: str) -> SimpleNamespace:
            kind, held = heads.get(name, ("BRANCH", VERIFIED)) if nessie.merges else ("BRANCH", VERIFIED)
            return SimpleNamespace(hash=held, kind=kind, name=name)

        nessie.reference = reference  # type: ignore[method-assign]
        proof.entries = lambda _: [module.TABLE]
        return proof, nessie, module

    def test_a_merge_reply_that_nessie_does_not_confirm_saves_no_hash_and_goes_no_further(self) -> None:
        tag = f"proof_tag_{RUN_ID}"
        for label, heads in (
            ("the trunk is elsewhere", {"trunk": ("BRANCH", BASE), tag: ("TAG", MERGED)}),
            ("the tag is elsewhere", {"trunk": ("BRANCH", MERGED), tag: ("TAG", BASE)}),
            ("a branch of the tag's name", {"trunk": ("BRANCH", MERGED), tag: ("BRANCH", MERGED)}),
        ):
            with self.subTest(label):
                proof, _, _ = self.confirmed_proof(heads)
                self.assertIsNone(proof.merge_and_tag(owned(proof, f"proof_{RUN_ID}", {"branch_hash": VERIFIED, "snapshot_id": 1})))
                self.assertEqual("", proof.merged_hash)
                self.assertNotIn(MERGED, texts(proof.record))
                self.assertEqual(["merge and tag"], self.failed(proof))

    def test_a_merge_that_nessie_confirms_saves_its_hash_and_tag(self) -> None:
        tag = f"proof_tag_{RUN_ID}"
        proof, _, _ = self.confirmed_proof({"trunk": ("BRANCH", MERGED), tag: ("TAG", MERGED)})
        self.assertEqual((MERGED, tag), proof.merge_and_tag(owned(proof, f"proof_{RUN_ID}", {"branch_hash": VERIFIED, "snapshot_id": 1})))
        self.assertEqual((MERGED, MERGED), (proof.merged_hash, proof.registry.hashes[tag]))

    def test_the_tag_is_on_the_list_of_the_run_before_it_is_created(self) -> None:
        proof, nessie, _ = self.confirmed_proof({"trunk": ("BRANCH", MERGED)})

        def stopped(*_: Any) -> SimpleNamespace:
            raise Stop

        nessie.create_tag = stopped  # type: ignore[method-assign,assignment]
        with self.assertRaises(Stop):
            proof.merge_and_tag(owned(proof, f"proof_{RUN_ID}", {"branch_hash": VERIFIED, "snapshot_id": 1}))
        self.assertIn(f"proof_tag_{RUN_ID}", proof.registry.added)
        self.assertNotIn(f"proof_tag_{RUN_ID}", proof.registry.hashes)

    def test_a_job_s_branch_is_on_the_list_of_the_run_before_the_job_starts(self) -> None:
        proof, _, module = self.proof(VERIFIED)
        del proof.run_job

        def job(*_: Any, **__: Any) -> Any:
            raise Stop

        proof.stack = SimpleNamespace(job=job)
        with self.assertRaises(Stop):
            module.Proof.run_job(proof, f"proof_{RUN_ID}", 10)
        self.assertEqual(([f"proof_{RUN_ID}"], {}), (proof.registry.added, proof.registry.hashes))

    def test_the_later_write_is_merged_at_the_hash_that_its_job_reported_and_a_moved_branch_fails_it(self) -> None:
        proof, nessie, _ = self.proof(VERIFIED, stop=True)
        with self.assertRaises(Stop):
            proof.later_write({"rows": 10, "snapshot_id": 1})
        self.assertEqual([VERIFIED], nessie.of(f"proof_later_{RUN_ID}"))
        proof, nessie, _ = self.proof(MOVED)
        proof.trino_rows = proof.trino_snapshot = proof.table_snapshot = lambda *_: self.fail("a moved branch is read after no merge")
        proof.later_write({"rows": 10, "snapshot_id": 1})
        self.assertEqual([], nessie.merges)
        self.assertEqual(["later write"], self.failed(proof))


OWN, OTHER, LATER = f"proof_{RUN_ID}", "other_private_ref", f"proof_later_{RUN_ID}"


def job_reply(branch: str, rows: int, snapshot: int, change: dict[str, Any] | None = None) -> dict[str, Any]:
    """The reply of the catalog proof job in its whole form."""
    return {
        "branch": branch,
        "branch_hash": VERIFIED,
        "table": "catalog_proof.numbers",
        "rows": rows,
        "memory_limit_mib": 2048,
        "python_version": "3.14.0",
        "uid": 185,
        "snapshot_id": snapshot,
        "spark_version": "4.1.4",
        "jvm_max_heap_mib": 1536,
        **(change or {}),
    }


def branch_line(rows_match: bool = True, snapshot: int = 1) -> str:
    return "BRANCH " + json.dumps({"rows_match": rows_match, "snapshot_id": snapshot}) + "\n"


class CatalogFirstWriteGate(unittest.TestCase):
    """The first write merges only after every one of its checks passed, and only the branch that the runner chose at the hash that it verified there."""

    def proof(
        self,
        *,
        reply: dict[str, Any] | None = None,
        without: str = "",
        heads: dict[str, str] | None = None,
        left: list[str] | None = None,
        refused: bool = True,
        read: tuple[int, str] | None = None,
        held_snapshot: int = 1,
    ) -> Any:
        module = import_runner("catalog_proof")
        nessie = Nessie(heads or {OWN: VERIFIED}, other=BASE)
        proof = bare_run(module, "Proof", nessie)
        proof.name = lambda stem: f"{stem}_{RUN_ID}"
        answer = job_reply(OWN, 10, 1, reply)
        answer.pop(without, None)
        second = results.line(module.CONFLICT_ROW) if refused else ""

        def job(arguments: list[str], *_: Any, **__: Any) -> tuple[int, str, str, float]:
            if arguments[arguments.index("--rows") + 1] == "3":
                return 1 if refused else 0, "", second, 1.0
            return 0, "RESULT " + json.dumps(answer) + "\n", CLOSED, 1.0

        code, line = read or (0, branch_line())
        local = module.Local(Path("."), Path("."), "p2_test")
        proof.stack = SimpleNamespace(spark_containers=lambda: list(left or []), job=job, read_branch=lambda *_: (code, line, "", 1.0), target=local)
        proof.branch_arguments = lambda branch, *extra: ["--branch", branch, *extra]
        proof.table_snapshot = lambda _: held_snapshot
        missing = module.TrinoError("TABLE_NOT_FOUND", error_name="TABLE_NOT_FOUND")

        def query(sql: str) -> list[list[str]]:
            if sql == "SHOW SCHEMAS FROM lake":
                return [["information_schema"]]
            raise missing

        proof.trino = SimpleNamespace(query=query)
        proof.trunk = f"proof_trunk_{RUN_ID}"
        proof.entries = lambda _: [module.TABLE]
        branch_of = nessie.reference

        def reference(name: str) -> SimpleNamespace:
            # After the merge, Nessie confirms it: the trunk is at the merged hash and the run's tag is a tag at it.
            if nessie.merges and name in (f"proof_trunk_{RUN_ID}", f"proof_tag_{RUN_ID}"):
                return SimpleNamespace(hash=MERGED, kind="TAG" if name == f"proof_tag_{RUN_ID}" else "BRANCH", name=name)
            return branch_of(name)

        nessie.reference = reference  # type: ignore[method-assign]
        reached: list[str] = []
        proof.read_at_tag = lambda *_: reached.append("read at the tag")
        for name in ("read_only", "exec_transport", "later_write", "failed_job", "restart", "limits_and_users", "bounded_failures"):
            setattr(proof, name, lambda *_, name=name: reached.append(name))
        with mock.patch.object(module, "ports_case", lambda *_: None):
            module.run_cases(proof, "", None)
        return proof, nessie, reached

    def nothing_merged(self, **change: Any) -> None:
        proof, nessie, reached = self.proof(**change)
        self.assertEqual(([], []), (nessie.merges, reached), [(item.case, item.passed) for item in proof.record.observations])
        self.assertTrue(any(not item.passed for item in proof.record.observations))

    def test_a_first_write_whose_checks_all_pass_merges_its_own_branch_at_the_verified_hash(self) -> None:
        proof, nessie, reached = self.proof()
        self.assertEqual([VERIFIED], nessie.of(OWN), [(item.case, item.passed, item.observed) for item in proof.record.observations])
        self.assertIn("read at the tag", reached)

    def test_a_reply_that_names_another_branch_merges_nothing(self) -> None:
        self.nothing_merged(reply={"branch": OTHER}, heads={OWN: VERIFIED, OTHER: VERIFIED})

    def test_a_reply_that_is_not_the_whole_closed_form_merges_nothing(self) -> None:
        changes: dict[str, dict[str, Any]] = {
            "no snapshot_id": {"without": "snapshot_id"},
            "a key more": {"reply": {"note": "x"}},
            "rows as text": {"reply": {"rows": "10"}},
            "a snapshot that is a Boolean": {"reply": {"snapshot_id": True}},
            "other rows than asked for": {"reply": {"rows": 24}},
        }
        for label, change in changes.items():
            with self.subTest(label):
                self.nothing_merged(**change)

    def test_the_rows_and_the_snapshot_are_confirmed_on_the_private_branch_before_the_merge(self) -> None:
        changes: dict[str, dict[str, Any]] = {
            "the rows on the branch differ": {"read": (0, branch_line(rows_match=False))},
            "the read of the branch fails": {"read": (1, "")},
            "the read gives no closed reply": {"read": (0, "BRANCH {}\n")},
            "the branch's own read has another snapshot": {"read": (0, branch_line(snapshot=2))},
            "Nessie holds another snapshot": {"held_snapshot": 2},
        }
        for label, change in changes.items():
            with self.subTest(label):
                self.nothing_merged(**change)

    def test_a_first_write_with_any_failed_check_merges_nothing_and_runs_no_later_case(self) -> None:
        cases: dict[str, dict[str, Any]] = {
            "a container of the job is left": {"left": ["c1"]},
            "the branch is not at the reported hash": {"heads": {OWN: MOVED}},
            "the second job was not refused": {"refused": False},
        }
        for label, change in cases.items():
            with self.subTest(label):
                self.nothing_merged(**change)


class CatalogLaterWriteGate(unittest.TestCase):
    """The later write is merged only after its reply is the closed form for its own branch and its rows and snapshot are confirmed on that branch."""

    def later(self, *, reply: dict[str, Any] | None = None, read: str = "", held_snapshot: int = 2) -> tuple[Any, Nessie]:
        module = import_runner("catalog_proof")
        nessie = Nessie({LATER: VERIFIED, OTHER: VERIFIED}, stop_at="*")
        proof = bare_run(module, "Proof", nessie)
        proof.name = lambda stem: f"{stem}_{RUN_ID}"
        proof.merged_hash = "e" * 64
        answer = job_reply(LATER, 25, 2, reply)
        proof.stack = SimpleNamespace(
            job=lambda *_, **__: (0, "RESULT " + json.dumps(answer) + "\n", CLOSED, 1.0),
            read_branch=lambda *_: (0, read or branch_line(snapshot=2), "", 1.0),
        )
        proof.branch_arguments = lambda branch, *extra: ["--branch", branch, *extra]
        proof.table_snapshot = lambda _: held_snapshot
        with contextlib.suppress(Stop):
            proof.later_write({"rows": 10, "snapshot_id": 1})
        return proof, nessie

    def test_a_confirmed_later_write_is_merged_at_its_hash(self) -> None:
        proof, nessie = self.later()
        self.assertEqual([VERIFIED], nessie.of(LATER), [(item.case, item.observed) for item in proof.record.observations])

    def test_a_later_write_that_is_not_confirmed_merges_nothing(self) -> None:
        changes: dict[str, dict[str, Any]] = {
            "another branch with 24 rows": {"reply": {"branch": OTHER, "rows": 24}},
            "24 rows": {"reply": {"rows": 24}},
            "the rows on the branch differ": {"read": branch_line(rows_match=False, snapshot=2)},
            "Nessie holds another snapshot": {"held_snapshot": 3},
        }
        for label, change in changes.items():
            with self.subTest(label):
                proof, nessie = self.later(**change)
                self.assertEqual([], nessie.merges)
                self.assertTrue(any(not item.passed for item in proof.record.observations))


class CatalogPinnedReads(unittest.TestCase):
    """Both private reads of the catalog proof are made as of the commit that is merged, and no job stream reaches the log or a record."""

    MARKER = "763846271"

    def test_the_branch_program_reads_as_of_the_hash_that_it_is_given(self) -> None:
        module = import_runner("catalog_proof")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="branch_program_")))
        (folder / "spark").mkdir()
        (folder / "spark" / "__init__.py").write_text("")
        (folder / "spark" / "session.py").write_text(
            "import json, sys\n\n\ndef start_deadline(*_):\n    return None\n\n\ndef build_session(*arguments):\n"
            "    sys.stdout.write(json.dumps(arguments))\n    sys.exit(0)\n"
        )
        done = run_command(sys.executable, ["-B", "-c", module.BRANCH_PROGRAM, BRANCH, "10", VERIFIED], cwd=folder, env={}, timeout=60)
        self.assertEqual((0, ["catalog_proof", BRANCH, VERIFIED]), (done.returncode, json.loads(done.stdout or "[]")), done.stderr)

    def test_the_later_write_reads_and_checks_the_commit_that_it_merges(self) -> None:
        module = import_runner("catalog_proof")
        nessie = Nessie({LATER: VERIFIED}, stop_at="*")
        proof = bare_run(module, "Proof", nessie)
        proof.name = lambda stem: f"{stem}_{RUN_ID}"
        proof.branch_arguments = lambda branch, *extra: ["--branch", branch, *extra]
        reads: list[tuple[Any, ...]] = []
        asked: list[str] = []

        def read(*arguments: Any) -> tuple[int, str, str, float]:
            reads.append(arguments)
            nessie.heads[LATER] = MOVED
            return 0, branch_line(snapshot=2), "", 1.0

        def held(reference: str) -> int:
            asked.append(reference)
            return 2

        answer = job_reply(LATER, 25, 2)
        proof.stack = SimpleNamespace(job=lambda *_, **__: (0, "RESULT " + json.dumps(answer) + "\n", CLOSED, 1.0), read_branch=read)
        proof.table_snapshot = held
        with contextlib.suppress(Stop):
            proof.later_write({"rows": 10, "snapshot_id": 1})
        self.assertEqual([(LATER, 25, VERIFIED)], reads)
        self.assertEqual([f"{LATER}@{VERIFIED}"], asked)
        self.assertEqual([VERIFIED], nessie.of(LATER))

    def test_no_case_that_reads_a_job_s_error_output_records_any_of_it(self) -> None:
        module = import_runner("catalog_proof")
        proof = bare_run(module, "Proof", Nessie())
        proof.name = lambda stem: f"{stem}_{RUN_ID}"
        proof.branch_arguments = lambda branch, *extra: ["--branch", branch, *extra]
        errors = f"held rows {self.MARKER} 600 MiB compose/limits.yml\n"
        proof.stack = SimpleNamespace(
            job=lambda *_, **__: (1, "", errors, 1.0),
            spark_containers=lambda: [],
            target=SimpleNamespace(run=lambda *_: (0, "", ""), write_text=lambda *_: None),
        )
        proof.bounded_failures()
        proof.too_small_limit("limits.env")
        self.assertEqual(3, len(proof.record.observations))
        self.assertNotIn(self.MARKER, texts(proof.record))

    def test_what_the_job_says_of_its_memory_user_and_versions_is_recorded_as_flags(self) -> None:
        module = import_runner("catalog_proof")
        proof = bare_run(module, "Proof", Nessie())
        proof.stack = SimpleNamespace(docker_out=lambda *_: (0, "1"), container=lambda _: "id", target=SimpleNamespace(run=lambda *_: (0, "1000", "")))
        number = int(self.MARKER)
        proof.limits_and_users(
            {"memory_limit_mib": number, "jvm_max_heap_mib": number, "uid": number, "python_version": f"3.14.{number}", "spark_version": f"{number}.0.0"}
        )
        self.assertEqual(4, len(proof.record.observations))
        self.assertNotIn(self.MARKER, texts(proof.record))


class RetentionWriteMerge(unittest.TestCase):
    def write(self, head: str, result: dict[str, Any], tail: str = "") -> tuple[Nessie, Callable[[], Any]]:
        module = import_runner("snapshot_retention")
        nessie = Nessie({"proof_10_x1": head}, stop_at="proof_10_x1")
        retention = module.Retention.__new__(module.Retention)
        retention.nessie, retention.suffix, retention.snapshots, retention.merged = nessie, "x1", {}, {}
        retention.registry, retention.entries = Names(), {}
        reply = {**self.full(module), **result}
        out = "RESULT " + json.dumps({name: value for name, value in reply.items() if value is not None}) + "\n" + tail
        retention.stack = SimpleNamespace(job=lambda *_: (0, out, CLOSED, 1.0))
        return nessie, lambda: retention.write(10)

    @staticmethod
    def full(module: ModuleType) -> dict[str, Any]:
        """A whole proof job reply for the branch and row count that ``write(10)`` asks for."""
        names = {"memory_limit_mib": 600, "python_version": "3.12.1", "uid": 1000, "spark_version": "4.0.1", "jvm_max_heap_mib": 400}
        return {"branch": "proof_10_x1", "branch_hash": VERIFIED, "table": module.proof.TABLE, "rows": 10, "snapshot_id": 7, **names}

    def test_the_write_is_merged_at_the_hash_that_its_job_reported(self) -> None:
        nessie, call = self.write(VERIFIED, {"branch_hash": VERIFIED})
        with self.assertRaises(Stop):
            call()
        self.assertEqual([VERIFIED], nessie.of("proof_10_x1"))

    def test_a_moved_branch_or_a_write_that_named_no_hash_raises_with_no_hash_in_the_message_and_merges_nothing(self) -> None:
        for head, result in ((MOVED, {"branch_hash": VERIFIED}), (VERIFIED, {"branch_hash": None})):
            with self.subTest(result=result):
                nessie, call = self.write(head, result)
                with self.assertRaises(RuntimeError) as caught:
                    call()
                self.assertEqual([], nessie.merges)
                self.assertNotIn(MOVED, str(caught.exception))
                self.assertNotIn(VERIFIED, str(caught.exception))

    def test_a_reply_that_is_not_the_whole_answer_for_this_write_merges_nothing(self) -> None:
        # Fix round 9, rule S8: a bare RESULT after the reply, or another branch, table or row count, or a snapshot ID that is no int, merges nothing.
        cases: list[tuple[dict[str, Any], str]] = [
            ({}, "RESULT\n"),
            ({}, "RESULT"),
            ({"branch": "proof_10_x2"}, ""),
            ({"table": "other.numbers"}, ""),
            ({"rows": 3}, ""),
        ]
        cases += [({"snapshot_id": True}, ""), ({"snapshot_id": "7"}, ""), ({"snapshot_id": 7.0}, ""), ({"snapshot_id": None}, "")]
        for result, tail in cases:
            with self.subTest(result=result, tail=tail):
                nessie, call = self.write(VERIFIED, result, tail)
                with self.assertRaises(RuntimeError) as caught:
                    call()
                self.assertNotIsInstance(caught.exception, Stop)
                self.assertEqual([], nessie.merges)


if __name__ == "__main__":
    unittest.main()
