"""The gate's entry points refuse, at runtime, every result that the gate did not issue after its own check of the evidence (``tests/fast/proven_gate.py``).

Nessie, Docker and the tag command are stand-ins; the runners are imported only where a case runs through their own code, and those cases skip when the
runner is not on this machine.

Failure modes covered here:

- A runner built a proof itself (an owned or credited result, a confirmed merge, a kept branch) and a merge, a tag, the registry or a check took it.
- A proof that the gate issued was copied, changed after it was issued or used by another run, and an entry point took it.
- A runner's own reading of a reply (a claim) was taken as the branch's head without a read of Nessie, or with a read that found the branch elsewhere.
- A merge that the target did not confirm ran its success callback, gave a head, or credited a kept branch that the merge had lost (round 14 Medium 1).
- A gated check was credited with a bool, for example ``built = code == 0`` for the image build (round 14 Medium 2).
- The tag command ran without a confirmed merge, or a runner ran it itself and handed only its exit to the gate (round 14 Medium 3).
- A runner settled the registry itself (a head, a creation, the end of a creation or a one-off's return) beside the gate.
"""

from __future__ import annotations

import copy
import json
import tempfile
import unittest
from functools import partial
from pathlib import Path
from types import CodeType, FunctionType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from tests.fast import proven_gate as gate
from tests.fast import run_data, run_minimal, run_registry
from tests.fast.host_nessie_stand_in import EMPTY, HostNessie
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import inspect_reply

H1, H2 = "1" * 64, "2" * 64
RUN_HEX, OTHER_HEX = "abcd0123", "abcd4567"
# A branch name holds the token of each run that registers it: a registry refuses an entry whose name does not hold its own run's token.
BRANCH = f"proof_{RUN_HEX}_{OTHER_HEX}"


class UnmadeMerge(HostNessie):
    """Nessie that makes no merge and answers that it did, with the target's unchanged hash. With ``lose`` it also loses the merge's source branch."""

    def __init__(self, lose: bool = False) -> None:
        super().__init__()
        self.lose = lose

    def serve_merge(self, path: str, payload: bytes | None) -> tuple[int, bytes]:
        name, _ = self.split(path, "/history/merge")
        if self.lose:
            self.references.pop(json.loads(payload or b"{}")["fromRefName"])
        return self.answer(200, {"wasApplied": True, "resultantTargetHash": self.head(name)})


def seeded(nessie: HostNessie) -> HostNessie:
    """``nessie`` with a first commit on main, so that a merge into it is not refused for a missing common ancestor."""
    nessie.commit("main", EMPTY, "seed", [{"type": "PUT", "key": {"elements": ["seed"]}, "content": {"type": "NAMESPACE", "elements": ["seed"]}}])
    return nessie


def written(nessie: HostNessie, branch: str) -> str:
    """Make ``branch`` from main and move it by one commit: its head."""
    nessie.create_branch(branch, "main")
    nessie.commit(
        branch, nessie.head(branch), "write", [{"type": "PUT", "key": {"elements": [branch]}, "content": {"type": "NAMESPACE", "elements": [branch]}}]
    )
    return nessie.head(branch)


def registry(folder: str, token: str = RUN_HEX) -> run_registry.Registry:
    return run_registry.Registry(Path(folder), token)


class Forged(unittest.TestCase):
    """A proof is made only by the gate: built beside it, copied, changed or brought from another run, it is refused."""

    def test_a_proof_built_beside_the_gate_is_refused_when_it_is_made(self) -> None:
        for build in (
            lambda: gate.Proven(gate.State.OWNED, BRANCH, H1),
            lambda: gate.Engine(0, "", ""),
            lambda: gate.Confirmed(BRANCH, "main", H1, H2),
        ):
            with self.subTest(build=build), self.assertRaises(gate.GateRefused):
                build()

    def test_a_result_that_proves_nothing_may_be_built_and_passes_nothing(self) -> None:
        for state in (gate.State.PENDING, gate.State.REFUSED, gate.State.UNPROVED, gate.State.CLAIMED):
            answer = gate.Proven(state, BRANCH, H1 if state is gate.State.CLAIMED else None)
            self.assertFalse(answer.owned or answer.passed)

    def issued(self, folder: str) -> tuple[HostNessie, run_registry.Registry, gate.Proven]:
        nessie, held = seeded(HostNessie()), registry(folder)
        head = written(nessie, BRANCH)
        return nessie, held, gate.held(nessie, held, gate.Proven(gate.State.CLAIMED, BRANCH, head))

    def test_a_copied_or_changed_proof_is_refused_by_each_entry_point(self) -> None:
        folder = self.enterContext(tempfile.TemporaryDirectory())
        nessie, held, proven = self.issued(folder)
        self.assertTrue(gate.genuine(proven, held))
        changed = gate.held(nessie, held, gate.Proven(gate.State.CLAIMED, BRANCH, proven.head))
        object.__setattr__(changed, "head", H2)
        for forged in (copy.copy(proven), copy.deepcopy(proven), changed):
            with self.subTest(forged=forged):
                self.assertFalse(gate.genuine(forged, held))
                entry = held.add("branch", f"{BRANCH}_{id(forged)}")
                self.assertFalse(gate.own(held, entry, forged))
                self.assertFalse(held.owns(entry))
                failed: list[bool] = []
                merged = gate.merge(nessie, held, forged, "main", "forged", failed=partial(failed.append, True))
                self.assertIsInstance(merged, gate.Pending)
                self.assertEqual([True], failed)
                with self.assertRaises(gate.GateRefused):
                    gate.tag(nessie, held, forged, "proof_tag", "main")

    def test_a_proof_of_another_run_is_refused(self) -> None:
        folder, other = (self.enterContext(tempfile.TemporaryDirectory()) for _ in range(2))
        _, held, proven = self.issued(folder)
        foreign = registry(other, OTHER_HEX)
        self.assertTrue(gate.genuine(proven, held))
        self.assertFalse(gate.genuine(proven, foreign))
        entry = foreign.add("branch", BRANCH)
        self.assertFalse(gate.own(foreign, entry, proven))
        self.assertFalse(foreign.owns(entry))


class Claims(unittest.TestCase):
    """A runner's reading of a reply is a claim: the gate owns the branch only at the head that its own one read finds."""

    def setUp(self) -> None:
        self.nessie = seeded(HostNessie())
        self.registry = registry(self.enterContext(tempfile.TemporaryDirectory()))
        self.head = written(self.nessie, BRANCH)

    def held(self, name: str, head: str | None) -> gate.Proven:
        return gate.held(self.nessie, self.registry, gate.Proven(gate.State.CLAIMED, name, head))

    def test_a_claim_at_the_head_that_the_read_finds_is_owned_there(self) -> None:
        proven = self.held(BRANCH, self.head)
        self.assertTrue(proven.owned)
        self.assertEqual(self.head, proven.head)

    def test_a_claim_with_no_head_is_owned_at_the_head_that_the_read_finds(self) -> None:
        self.assertEqual(self.head, self.held(BRANCH, None).head)

    def test_a_missing_incomplete_or_unconfirmed_claim_is_never_owned(self) -> None:
        for name, head in ((f"absent_{RUN_HEX}", self.head), (BRANCH, H2), (BRANCH, self.head[:32]), ("main", self.head)):
            with self.subTest(name=name, head=head):
                proven = self.held(name, head)
                self.assertFalse(proven.owned)
                self.assertIsNone(proven.head)

    def test_a_result_that_is_not_a_claim_is_given_back_unchanged(self) -> None:
        for state in (gate.State.PENDING, gate.State.REFUSED, gate.State.UNPROVED):
            answer = gate.Proven(state, BRANCH)
            self.assertIs(answer, gate.held(self.nessie, self.registry, answer))


class Merges(unittest.TestCase):
    """A merge is confirmed only when the target moved to the hash that Nessie answered; only then does its success callback run."""

    def merge(self, nessie: HostNessie, source: gate.Proven | None = None) -> tuple[gate.Merged, list[str], run_registry.Registry]:
        held = registry(self.enterContext(tempfile.TemporaryDirectory()))
        if source is None:
            source = gate.held(nessie, held, gate.Proven(gate.State.CLAIMED, BRANCH, written(nessie, BRANCH)))
        calls: list[str] = []
        merged = gate.merge(
            nessie, held, source, "main", "a write", failed=lambda: calls.append("failed"), confirmed=lambda result: calls.append(f"confirmed {result.head}")
        )
        return merged, calls, held

    def test_a_confirmed_merge_runs_its_success_callback_once_after_the_target_moved(self) -> None:
        nessie = seeded(HostNessie())
        merged, calls, held = self.merge(nessie)
        self.assertIsInstance(merged, gate.Confirmed)
        self.assertTrue(gate.genuine(merged, held))
        self.assertEqual([f"confirmed {nessie.head('main')}"], calls)

    def test_an_unconfirmed_merge_runs_only_the_failure_path_and_has_no_head(self) -> None:
        merged, calls, _ = self.merge(seeded(UnmadeMerge()))
        self.assertIsInstance(merged, gate.Pending)
        self.assertEqual(["failed"], calls)
        self.assertFalse(hasattr(merged, "head"))

    def test_a_missing_or_unproved_source_sends_no_merge(self) -> None:
        nessie = seeded(HostNessie())
        written(nessie, BRANCH)
        for source in (gate.Proven(gate.State.PENDING, BRANCH), gate.Proven(gate.State.CLAIMED, BRANCH, nessie.head(BRANCH))):
            with self.subTest(source=source):
                before = len(nessie.calls)
                merged, calls, _ = self.merge(nessie, source)
                self.assertIsInstance(merged, gate.Pending)
                self.assertEqual(["failed"], calls)
                self.assertEqual([], [call for call in nessie.calls[before:] if call[1].endswith("/history/merge")])

    def test_an_unconfirmed_merge_keeps_its_branch_only_while_it_is_at_its_head(self) -> None:
        for lose, kept in ((False, True), (True, False)):
            with self.subTest(lose=lose):
                merged, _, held = self.merge(seeded(UnmadeMerge(lose)))
                if not isinstance(merged, gate.Pending):
                    self.fail("an unconfirmed merge is pending")
                self.assertEqual(kept, merged.kept is not None and gate.genuine(merged.kept, held))
                self.assertEqual(kept, bool(gate.kept(held, [merged])))


class Tags(unittest.TestCase):
    """The gate runs the tag command itself, only at a confirmed head, and owns the tag only when one read finds it there."""

    def setUp(self) -> None:
        self.registry = registry(self.enterContext(tempfile.TemporaryDirectory()))
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.ran: list[list[str]] = []

    def command(self, nessie: HostNessie) -> Any:
        def run(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            self.ran.append([program, *arguments])
            words = arguments[arguments.index("--run-id") + 1], arguments[arguments.index("--hash") + 1]
            nessie.references[f"run-{words[0]}"] = ("TAG", words[1])
            return SimpleNamespace(returncode=0, stdout="tagged\n", stderr="")

        return mock.patch.object(gate, "run_command", side_effect=run)

    def test_the_tag_command_never_runs_without_a_confirmed_head(self) -> None:
        nessie = seeded(UnmadeMerge())
        source = gate.held(nessie, self.registry, gate.Proven(gate.State.CLAIMED, BRANCH, written(nessie, BRANCH)))
        pending = gate.merge(nessie, self.registry, source, "main", "a write", failed=lambda: None)
        with self.command(nessie):
            for proof in (pending, gate.Proven(gate.State.PENDING, "main"), gate.Proven(gate.State.CLAIMED, "main", nessie.head("main"))):
                with self.subTest(proof=proof), self.assertRaises(gate.GateRefused):
                    gate.tag_run(nessie, self.registry, proof, RUN_HEX, self.folder, nessie_uri="http://nessie.invalid")
        self.assertEqual([], self.ran)

    def test_the_tag_command_runs_the_tag_module_at_the_confirmed_head_and_its_tag_is_read_back(self) -> None:
        nessie = seeded(HostNessie())
        source = gate.held(nessie, self.registry, gate.Proven(gate.State.CLAIMED, BRANCH, written(nessie, BRANCH)))
        merged = gate.merge(nessie, self.registry, source, "main", "a write", failed=lambda: None)
        self.assertIsInstance(merged, gate.Confirmed)
        with self.command(nessie):
            result = gate.tag_run(nessie, self.registry, merged, RUN_HEX, self.folder, nessie_uri="http://nessie.invalid")
        self.assertEqual(1, len(self.ran))
        self.assertEqual(["-m", "scripts.stack.tags", "tag", "--run-id", RUN_HEX, "--hash", nessie.head("main")], self.ran[0][1:8])
        self.assertTrue(result.tag.owned and gate.genuine(result.tag, self.registry))
        self.assertEqual((0, "tagged\n"), (result.code, result.out))


class Engine(unittest.TestCase):
    """An engine step is a Docker command that the gate runs itself: its exit 0 alone credits the step and records what it made."""

    def run_engine(self, code: int) -> tuple[gate.Engine, run_registry.Registry, run_registry.Entry, list[str]]:
        held = registry(self.enterContext(tempfile.TemporaryDirectory()))
        entry = held.add("image", f"surgical-risk-spark:engine-{RUN_HEX}-{code}")
        programs: list[str] = []

        def run(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            programs.append(program)
            return SimpleNamespace(returncode=code, stdout="", stderr="")

        with mock.patch.object(gate, "run_command", side_effect=run):
            result = gate.engine(held, ["build", "--tag", entry.name, "."], timeout=5, made=entry)
        return result, held, entry, programs

    def test_exit_0_credits_the_step_and_records_the_creation(self) -> None:
        result, held, entry, programs = self.run_engine(0)
        self.assertEqual(["docker"], programs)
        self.assertTrue(result.passed and gate.genuine(result, held))
        self.assertTrue(held.owns(entry))

    def test_another_exit_credits_nothing_and_records_nothing(self) -> None:
        result, held, entry, _ = self.run_engine(1)
        self.assertFalse(result.passed)
        self.assertEqual(1, result.code)
        self.assertFalse(held.owns(entry))


# The required arguments of a runner's ``main``: a path that nothing reads, since the stand-in ``minimal_run`` runs no step.
RUN_ARGUMENTS = {"bronze_decode": ("--landed-cache", "/nonexistent/landed")}


def captured_run(name: str) -> run_minimal.MinimalRun:
    """The run that the runner's ``main`` makes, with its record, caught before it starts anything: ``minimal_run`` is a stand-in."""
    runner = import_runner(name)
    caught: list[run_minimal.MinimalRun] = []

    def catch(run: run_minimal.MinimalRun, *_: object, **__: object) -> int:
        caught.append(run)
        return 0

    with mock.patch.object(run_minimal, "minimal_run", side_effect=catch), mock.patch("sys.argv", [name, *RUN_ARGUMENTS.get(name, ())]):
        runner.main()
    return caught[0]


# The checks of each runner whose verdict an engine exit, a merge, a tag, a branch head or a keep decision gives: only a proof that the gate issued passes
# them, never a bool.
GATED = {
    "catalog_proof": ("image build", "merge and tag", "warehouse volume owner"),
    "snapshot_retention": ("image build", "tag step", "first start"),
    "bronze_clinical_lab": ("image build", "warehouse volume", "first start", "warehouse volume owner"),
    "bronze_decode": ("image build", "warehouse volume", "warehouse volume owner", "services"),
    "stack_nessie": (
        "merge",
        "tag on the merged hash",
        "first start",
        "restart of Nessie",
        "restart of PostgreSQL",
        "second start of the stack",
        "Nessie with a wrong database password",
        "Nessie with the right password again",
    ),
}
# Round 16 Highs 4 and 5: the kind of proof that each of these checks takes, as its runner declares it: an engine step that the gate ran, or the owner
# that a gate-run read of the warehouse volume found.
KINDS = {
    "bronze_decode": {"image build": "engine", "warehouse volume": "engine", "services": "engine", "warehouse volume owner": "owner"},
    "stack_nessie": {
        "first start": "engine",
        # Round 18: a restart takes the gate's read of the container's state before and after it.
        "restart of Nessie": "restart",
        "restart of PostgreSQL": "restart",
        "second start of the stack": "engine",
        "Nessie with a wrong database password": "engine",
        "Nessie with the right password again": "engine",
    },
    "catalog_proof": {"warehouse volume owner": "owner"},
    "bronze_clinical_lab": {"warehouse volume owner": "owner"},
}


class GatedChecks(unittest.TestCase):
    """A gated check of a runner's record is never passed by a bool, whatever expression made it (round 14 Medium 2: ``built = code == 0``)."""

    def test_a_bool_never_passes_a_gated_check_and_the_record_fails_it(self) -> None:
        for name, cases in GATED.items():
            run = captured_run(name)
            for case in cases:
                with self.subTest(runner=name, case=case):
                    with self.assertRaises(gate.GateRefused):
                        run.record.check(case, "setup", "planted", True)
                    self.assertEqual([False], [item.passed for item in run.record.observations if item.case == case])

    def test_each_engine_step_and_the_volume_owner_take_the_gate_s_own_proof(self) -> None:
        for name, kinds in KINDS.items():
            declared = import_runner(name).GATED_CHECKS
            for case, kind in kinds.items():
                with self.subTest(runner=name, case=case):
                    self.assertIn(kind, declared.get(case, ()))

    def test_a_false_bool_records_a_gated_check_as_failed(self) -> None:
        run = captured_run("snapshot_retention")
        self.assertFalse(run.record.check("image build", "setup", "planted", False))

    def test_only_a_genuine_proof_of_the_run_passes_a_gated_check(self) -> None:
        run = captured_run("snapshot_retention")
        run.runs = Path(self.enterContext(tempfile.TemporaryDirectory()))
        run.start()
        nessie = seeded(HostNessie())
        owned = gate.held(nessie, run.registry, gate.Proven(gate.State.CLAIMED, BRANCH, written(nessie, BRANCH)))
        foreign = gate.held(nessie, registry(self.enterContext(tempfile.TemporaryDirectory()), OTHER_HEX), gate.Proven(gate.State.CLAIMED, BRANCH, None))
        case, steps = "the unmerged branch named as the trunk", (gate.branch_step(BRANCH),)
        self.assertTrue(run.record.proved(case, "control", "planted", owned, steps=steps))
        for proof in (True, copy.copy(owned), foreign, gate.Proven(gate.State.PENDING, BRANCH)):
            with self.subTest(proof=proof):
                self.assertFalse(run.record.proved(case, "control", "planted", proof, steps=steps))
        self.assertFalse(run.record.proved(case, "control", "planted", owned, steps=steps, also=False))
        self.assertFalse(run.record.proved(case, "control", "planted", owned, steps=(gate.branch_step(f"{BRANCH}_other"),)))
        self.assertFalse(run.record.proved("tag step", "control", "planted", owned, steps=(gate.tag_step(BRANCH),)))


class RunnerSettlement(unittest.TestCase):
    """A gated runner's own code never settles its gated registry: only the gate does (round 16 High 3: the gate's token, not the caller's file)."""

    def test_a_settlement_written_in_a_runner_is_refused(self) -> None:
        for name in ("snapshot_retention", "catalog_proof", "stack_nessie"):
            runner = import_runner(name)
            planted = "def confirm(r, e):\n    r.confirm(e, '1' * 64)\ndef made(r, e):\n    r.created(e)\ndef ended(r, e):\n    r.end_creation(e, 1)\n"
            # The planted settlement, compiled as the runner's own code: each function's code object is taken from the module's constants.
            codes = [item for item in compile(planted, str(runner.__file__), "exec").co_consts if isinstance(item, CodeType)]
            namespace = {code.co_name: FunctionType(code, {}) for code in codes}
            held = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), RUN_HEX, gated=True)
            for function, kind in (("confirm", "branch"), ("made", "image"), ("ended", "image")):
                with self.subTest(runner=name, call=function), self.assertRaises(gate.GateRefused):
                    namespace[function](held, held.add(kind, f"{kind}_{function}_{RUN_HEX}"))


class KeptBranch(unittest.TestCase):
    """Round 14 Medium 1: the retention teardown credits a kept branch only from the gate's read of that branch at its expected head."""

    def finalize(self, lose: bool) -> tuple[dict[str, object] | None, str]:
        retention = import_runner("snapshot_retention")
        stack = retention.rs
        catalog = seeded(UnmadeMerge(lose))
        record = run_minimal.MinimalRecord(
            feature="tag and snapshot retention: tags, table maintenance and object expiration",
            slug="snapshot_retention",
            rerun=".venv/bin/python -m tests.e2e.snapshot_retention",
            sources=tuple(Path(str(module.__file__)) for module in (retention, stack, retention.proof)),
        )
        run_data.admit_no_case_tables(record)
        run = run_minimal.MinimalRun(record, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_kept_r15_"))), token=RUN_HEX)
        project = stack.project_of(run.token)
        holding = [f"{project}_{name}" for name in (stack.proof.CATALOG_VOLUME, stack.proof.WAREHOUSE_VOLUME)]
        present = set(holding)
        kept: list[Any] = []

        def docker(words: list[str]) -> tuple[int, str]:
            if words[:2] == ["volume", "inspect"]:
                return (0, inspect_reply(words, {run_registry.COMPOSE_LABEL: project})) if words[-1] in present else (1, "")
            if words[:2] == ["volume", "rm"]:
                present.discard(words[-1])
                return 0, ""
            if words[:2] == ["volume", "ls"]:
                return 0, "".join(f"{name}\n" for name in sorted(present))
            if "ls" in words or "ps" in words:
                return 0, ""
            raise AssertionError("an engine command that the synthetic engine does not know")

        def job(arguments: list[str]) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            head = written(catalog, branch)
            reply = {
                "branch": branch, "branch_hash": head, "table": retention.proof.TABLE, "rows": 10, "memory_limit_mib": 1, "python_version": "3.14.0",
                "uid": 1, "snapshot_id": 31, "spark_version": "4.1.4", "jvm_max_heap_mib": 1,
            }  # fmt: skip
            return 0, "RESULT " + json.dumps(reply) + "\n", results.line("catalog_proof_branch_created") + results.line("exited_0"), 0.1

        def steps() -> None:
            for name in holding:
                run.registry.created(run.registry.add("volume", name, f"{run_registry.COMPOSE_LABEL}={project}"))
            environment = SimpleNamespace(stack=SimpleNamespace(job=job), nessie=catalog, trino=None, scratch=run.folder)
            retention.Retention(environment, record, run.registry, kept).write(10)

        with mock.patch.object(run_registry, "local_docker", return_value=docker):
            run_minimal.minimal_run(run, steps, lambda done: stack.remove_run_project(run, done, kept), lambda: stack.read_back(run, kept))
        case = next((item for item in record.observations if isinstance(item, run_minimal.MinimalObservation) and item.case == stack.KEPT_CASE), None)
        return (None if case is None else case.values["flags"]), record.cleanup

    def test_a_branch_lost_during_an_unconfirmed_merge_is_not_credited_as_kept(self) -> None:
        flags, cleanup = self.finalize(lose=True)
        self.assertIsNotNone(flags)
        self.assertFalse(flags["the branch kept"] if flags else True)
        self.assertNotEqual(run_minimal.CLEAN, cleanup)

    def test_a_branch_at_its_head_after_an_unconfirmed_merge_is_kept_with_its_volumes(self) -> None:
        flags, _ = self.finalize(lose=False)
        self.assertEqual({"the branch kept": True, "the catalog volume kept": True, "the warehouse volume kept": True}, flags)


if __name__ == "__main__":
    unittest.main()
