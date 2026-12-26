"""Each proof of the gate is bound to the step that it proves, each issuing function reads its evidence first, and a gated run's registry takes a settlement
only from the gate (``tests/fast/proven_gate.py``, round 16).

Nessie and Docker are stand-ins; no container runs.

Failure modes covered here:

- A public function of the gate issued an owned proof without any read (``owned_proof``), so a runner could own any branch at any hash.
- A gated check took any genuine passing proof: an engine exit passed a merge check, the kept branch of a merge that was not confirmed passed a check, and
  one proof filled several places of one check.
- The tag command ran at the head of an owned branch that was never merged; a merge took a confirmed merge or a tag as its source.
- A gated run's registry took a settlement that a runner's own code made through a thread, a ``contextlib`` callback or a helper module, because the
  refusal read only the file of its immediate caller.
- The warehouse volume's owner was credited from the exit of the ``chown`` one-off, not from a read of the owner that the volume holds.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import inspect
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.fast import admitted_launch, local_secrets, run_minimal, run_registry
from tests.fast import proven_gate as gate
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.host_nessie_stand_in import EMPTY, HostNessie

H1 = "1" * 64
RUN_HEX = "abcd0123"
BRANCH = f"proof_{RUN_HEX}_one"
OTHER = f"proof_{RUN_HEX}_two"
GATE_FILE = Path(gate.__file__)


def seeded() -> HostNessie:
    nessie = HostNessie()
    nessie.commit("main", EMPTY, "seed", [{"type": "PUT", "key": {"elements": ["seed"]}, "content": {"type": "NAMESPACE", "elements": ["seed"]}}])
    return nessie


def written(nessie: HostNessie, branch: str) -> str:
    nessie.create_branch(branch, "main")
    nessie.commit(branch, nessie.head(branch), "w", [{"type": "PUT", "key": {"elements": [branch]}, "content": {"type": "NAMESPACE", "elements": [branch]}}])
    return nessie.head(branch)


def answered(code: int, out: str = "") -> Any:
    return mock.patch.object(gate, "run_command", return_value=SimpleNamespace(returncode=code, stdout=out, stderr=""))


class Folder(unittest.TestCase):
    def registry(self, *, gated: bool = False) -> run_registry.Registry:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_bindings_")))
        return run_registry.Registry(folder, RUN_HEX, gated=gated)

    def owned(self, registry: run_registry.Registry, nessie: HostNessie, branch: str = BRANCH) -> gate.Proven:
        return gate.held(nessie, registry, gate.Proven(gate.State.CLAIMED, branch, written(nessie, branch)))


def module_functions() -> dict[str, ast.FunctionDef]:
    tree = ast.parse(GATE_FILE.read_text())
    return {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}


def called_names(node: ast.AST) -> set[str]:
    return {call.func.id for call in ast.walk(node) if isinstance(call, ast.Call) and isinstance(call.func, ast.Name)}


def reads_evidence(node: ast.FunctionDef) -> bool:
    """Whether the function itself calls Nessie (a method of its ``nessie`` argument) or runs a command (``run_command``)."""
    for call in ast.walk(node):
        if not isinstance(call, ast.Call):
            continue
        target = call.func
        if isinstance(target, ast.Attribute) and isinstance(target.value, ast.Name) and target.value.id == "nessie":
            return True
        if isinstance(target, ast.Name) and target.id == "run_command":
            return True
    return False


def closure(name: str, functions: dict[str, ast.FunctionDef], test: Any) -> bool:
    """Whether ``name`` or a module function that it calls, at any depth, meets ``test``."""
    seen: set[str] = set()
    pending = [name]
    while pending:
        current = pending.pop()
        if current in seen or current not in functions:
            continue
        seen.add(current)
        if test(current, functions[current]):
            return True
        pending.extend(called_names(functions[current]))
    return False


class PublicNames(unittest.TestCase):
    """High 1: only the gate's entry points that read the evidence issue a proof."""

    def test_no_public_name_issues_a_proof_without_a_read_of_its_evidence(self) -> None:
        functions = module_functions()
        issuing = {"_issue"}
        public = sorted(name for name in functions if not name.startswith("_"))
        for name in public:
            issues = closure(name, functions, lambda current, _node: bool(called_names(functions[current]) & issuing))
            if not issues:
                continue
            with self.subTest(name=name):
                self.assertTrue(closure(name, functions, lambda _current, node: reads_evidence(node)), f"{name} issues a proof with no read")

    def test_the_owned_proof_maker_is_not_public(self) -> None:
        self.assertFalse(hasattr(gate, "owned_proof"))
        public = {name for name, value in vars(gate).items() if inspect.isfunction(value) and value.__module__ == gate.__name__ and not name.startswith("_")}
        self.assertNotIn("owned_proof", public)


class StepBinding(Folder):
    """High 2: a check passes only with proofs of the kinds that its runner declared for it, each of the exact step that the check names, each once."""

    def record(self, registry: run_registry.Registry, gated: dict[str, tuple[str, ...]]) -> run_minimal.MinimalRecord:
        made = run_minimal.MinimalRecord(feature="f", slug="s", rerun="r", sources=(), gated=gated)
        made.bind(registry)
        return made

    def test_an_engine_exit_never_passes_a_merge_check(self) -> None:
        held = self.registry()
        record = self.record(held, {"merge": ("merge",)})
        with answered(0):
            ran = gate.engine(held, ["version"], timeout=5)
        self.assertTrue(ran.passed)
        for steps in ((gate.merge_step(BRANCH, "main"),), (gate.engine_step(["version"]),)):
            with self.subTest(steps=steps):
                self.assertFalse(record.proved("merge", "control", "e", ran, steps=steps))

    def test_the_kept_branch_of_an_unconfirmed_merge_passes_no_check(self) -> None:
        held, nessie = self.registry(), seeded()
        owned = self.owned(held, nessie)
        with mock.patch.object(nessie, "merge", return_value=nessie.head("main")):
            pending = gate.merge(nessie, held, owned, "main", "m", failed=list)
        self.assertIsInstance(pending, gate.Pending)
        kept = pending.kept if isinstance(pending, gate.Pending) else None
        self.assertIsNotNone(kept)
        self.assertFalse(kept.passed if kept else True)
        record = self.record(held, {"merge": ("merge",), "branch": ("branch",)})
        self.assertFalse(record.proved("merge", "control", "e", kept, steps=(gate.merge_step(BRANCH, "main"),)))
        self.assertFalse(record.proved("branch", "control", "e", kept, steps=(gate.branch_step(BRANCH),)))

    def test_one_proof_fills_one_place_of_a_check(self) -> None:
        held, nessie = self.registry(), seeded()
        record = self.record(held, {"two branches": ("branch", "branch")})
        first = self.owned(held, nessie)
        steps = (gate.branch_step(BRANCH), gate.branch_step(BRANCH))
        self.assertFalse(record.proved("two branches", "control", "e", (first, first), steps=steps))
        again = gate.held(nessie, held, gate.Proven(gate.State.CLAIMED, BRANCH, first.head))
        self.assertTrue(record.proved("two branches", "control", "e", (first, again), steps=steps))

    def test_each_proof_passes_only_the_exact_step_that_it_proves(self) -> None:
        held, nessie = self.registry(), seeded()
        record = self.record(held, {"merge": ("merge",), "branch": ("branch",), "engine": ("engine",)})
        owned = self.owned(held, nessie)
        merged = gate.merge(nessie, held, owned, "main", "m", failed=list)
        self.assertIsInstance(merged, gate.Confirmed)
        with answered(0):
            ran = gate.engine(held, ["volume", "create", f"v_{RUN_HEX}"], timeout=5)
        cases: tuple[tuple[str, object, Any, bool], ...] = (
            ("merge", merged, gate.merge_step(BRANCH, "main"), True),
            ("merge", merged, gate.merge_step(OTHER, "main"), False),
            ("merge", merged, gate.merge_step(BRANCH, "trunk"), False),
            ("branch", owned, gate.branch_step(BRANCH), True),
            ("branch", owned, gate.branch_step(OTHER), False),
            ("branch", owned, gate.tag_step(BRANCH), False),
            ("engine", ran, gate.engine_step(["volume", "create", f"v_{RUN_HEX}"]), True),
            ("engine", ran, gate.engine_step(["volume", "create", f"w_{RUN_HEX}"]), False),
            ("engine", ran, gate.engine_step(["volume", "create"]), False),
        )
        for case, proof, step, passed in cases:
            with self.subTest(case=case, step=step):
                self.assertEqual(passed, record.proved(case, "control", "e", proof, steps=(step,)))

    def test_a_check_needs_its_declared_kinds_and_a_step_for_each_proof(self) -> None:
        held, nessie = self.registry(), seeded()
        owned = self.owned(held, nessie)
        record = self.record(held, {"branch": ("branch",)})
        self.assertFalse(record.proved("branch", "control", "e", owned, steps=()))
        self.assertFalse(record.proved("branch", "control", "e", owned))
        self.assertFalse(record.proved("not gated", "control", "e", owned, steps=(gate.branch_step(BRANCH),)))
        with self.assertRaises(ValueError):
            run_minimal.MinimalRecord(feature="f", slug="s", rerun="r", sources=(), gated={"x": ("anything",)})
        # The round 15 form, a tuple of names with no kinds, is refused as a whole.
        with self.assertRaises(TypeError):
            run_minimal.MinimalRecord(feature="f", slug="s", rerun="r", sources=(), gated=("merge", "tag step"))  # type: ignore[arg-type]

    def test_the_tag_command_runs_only_at_a_confirmed_merge(self) -> None:
        held, nessie = self.registry(), seeded()
        owned = self.owned(held, nessie)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        with answered(0) as ran, self.assertRaises(gate.GateRefused):
            gate.tag_run(nessie, held, owned, RUN_HEX, folder, nessie_uri="http://nessie.invalid")
        self.assertEqual(0, ran.call_count)

    def test_a_merge_takes_only_an_owned_branch_as_its_source(self) -> None:
        held, nessie = self.registry(), seeded()
        owned = self.owned(held, nessie)
        merged = gate.merge(nessie, held, owned, "main", "m", failed=list)
        self.assertIsInstance(merged, gate.Confirmed)
        tag = gate.tag(nessie, held, merged, f"tag_{RUN_HEX}", "main")
        self.assertTrue(tag.owned)
        for source in (merged, tag):
            with self.subTest(source=source):
                failed: list[bool] = []
                with mock.patch.object(nessie, "merge", side_effect=AssertionError("no merge is sent")):
                    result = gate.merge(nessie, held, source, "trunk", "m", failed=functools.partial(failed.append, True))
                self.assertIsInstance(result, gate.Pending)
                self.assertEqual([True], failed)


def settle_in_thread(call: Any) -> BaseException | None:
    caught: list[BaseException] = []

    def run() -> None:
        try:
            call()
        except BaseException as error:
            caught.append(error)

    worker = threading.Thread(target=run)
    worker.start()
    worker.join()
    return caught[0] if caught else None


class GatedRegistry(Folder):
    """High 3: a gated run's registry takes ``confirm``, ``created``, ``end_creation`` and ``one_off_returned`` only from the gate, whoever calls."""

    def entries(self, held: run_registry.Registry, label: str) -> dict[str, tuple[Any, ...]]:
        branch, image, container = (held.add(kind, f"{kind}_{label}_{RUN_HEX}") for kind in ("branch", "image", "container"))
        return {
            "confirm": (held.confirm, branch, H1),
            "created": (held.created, image),
            "end_creation": (held.end_creation, image, 1),
            "one_off_returned": (held.one_off_returned, container, 0),
        }

    def test_a_direct_threaded_callback_or_helper_settlement_is_refused(self) -> None:
        for way in ("direct", "thread", "exit stack", "partial"):
            held = self.registry(gated=True)
            for name, (method, *arguments) in self.entries(held, way.replace(" ", "_")).items():
                with self.subTest(way=way, call=name):
                    if way == "direct":
                        with self.assertRaises(gate.GateRefused):
                            method(*arguments)
                    elif way == "thread":
                        self.assertIsInstance(settle_in_thread(lambda method=method, arguments=arguments: method(*arguments)), gate.GateRefused)
                    elif way == "exit stack":
                        with self.assertRaises(gate.GateRefused), contextlib.ExitStack() as stack:
                            stack.callback(method, *arguments)
                    else:
                        with self.assertRaises(gate.GateRefused):
                            functools.partial(method, *arguments)()
                    self.assertFalse(held.owns(arguments[0]))

    def test_the_gate_settles_a_gated_registry(self) -> None:
        held, nessie = self.registry(gated=True), seeded()
        entry = held.add("branch", BRANCH)
        owned = self.owned(held, nessie)
        self.assertTrue(gate.own(held, entry, owned))
        self.assertTrue(held.owns(entry))
        image = held.add("image", f"image_{RUN_HEX}")
        with answered(0):
            self.assertTrue(gate.engine(held, ["build", "--tag", image.name, "."], timeout=5, made=image).passed)
        self.assertTrue(held.owns(image))

    def test_a_record_with_gated_checks_gates_the_registry_that_it_is_bound_to(self) -> None:
        held = self.registry()
        record = run_minimal.MinimalRecord(feature="f", slug="s", rerun="r", sources=(), gated={"image build": ("engine",)})
        record.bind(held)
        entry = held.add("image", f"image_{RUN_HEX}")
        self.assertIsInstance(settle_in_thread(lambda: held.created(entry)), gate.GateRefused)
        self.assertFalse(held.owns(entry))

    def test_a_minimal_run_of_a_gated_record_starts_a_gated_registry(self) -> None:
        record = run_minimal.MinimalRecord(feature="f", slug="gated_start", rerun="r", sources=(), gated={"image build": ("engine",)})
        run = run_minimal.MinimalRun(record, Path(self.enterContext(tempfile.TemporaryDirectory())), token=RUN_HEX)
        run.start()
        self.assertTrue(run.registry.gated)
        with self.assertRaises(gate.GateRefused):
            run.registry.created(run.registry.add("image", f"image_{RUN_HEX}"))

    def test_the_shared_one_off_launcher_refuses_a_gated_registry(self) -> None:
        held = self.registry(gated=True)
        entry = held.add("container", f"one_off_{RUN_HEX}")
        launched: list[bool] = []

        def launch() -> int:
            launched.append(True)
            return 0

        with self.assertRaises(gate.GateRefused):
            admitted_launch.settled_one_off(held, entry, lambda _words: (0, ""), launch)
        self.assertEqual([], launched)
        self.assertFalse(held.owns(entry))

    def test_a_registry_that_is_not_gated_takes_its_settlements_as_before(self) -> None:
        held = self.registry()
        entry = held.add("image", f"image_{RUN_HEX}")
        held.created(entry)
        self.assertTrue(held.owns(entry))


class VolumeOwner(Folder):
    """High 5: the warehouse volume's owner is credited only from a read of the owner that the volume holds, by a one-off that the gate runs."""

    OWNER = "185:185"

    def setUp(self) -> None:
        self.held = self.registry(gated=True)
        self.record = run_minimal.MinimalRecord(feature="f", slug="s", rerun="r", sources=(), gated={local_secrets.VOLUME_OWNER: ("owner",)})
        self.record.bind(self.held)
        self.volume = f"p_{RUN_HEX}_warehouse"

    def read(self, code: int, out: str) -> object:
        entry = self.held.add("container", f"p_{RUN_HEX}-owner-{len(self.held.entries('container'))}")
        listing = mock.patch.object(run_registry, "volume_names", return_value=frozenset())
        # The engine shows the read's exit for its container (round 18: the gate reads a one-off's exit from the engine's state).
        engine = OneOffEngine(lambda _words, _stdin: (code, out, ""))
        with listing, mock.patch.object(gate, "run_command", engine):
            proof = gate.volume_owner(self.held, entry, self.volume, "spark:test", self.OWNER, timeout=5)
        words = next(iter(engine.created.values()))
        self.assertIn(f"{self.volume}:/w", words)
        self.assertIn("stat", words)
        return proof

    def test_only_a_read_of_the_expected_owner_passes_the_check(self) -> None:
        for code, out, passed in (
            (0, "185:185\n", True),
            (0, "0:0\n", False),
            (0, "185:185", False),
            (0, "185:185\n185:185\n", False),
            (1, "185:185\n", False),
        ):
            with self.subTest(code=code, out=out):
                proof = self.read(code, out)
                self.assertEqual(passed, local_secrets.volume_owner_given(self.record, proof, self.volume, self.OWNER))

    def test_the_exit_of_the_chown_one_off_alone_passes_nothing(self) -> None:
        entry = self.held.add("container", f"p_{RUN_HEX}-chown")
        engine = OneOffEngine(lambda _words, _stdin: (0, "", ""))
        with mock.patch.object(run_registry, "volume_names", return_value=frozenset()), mock.patch.object(gate, "run_command", engine):
            chown = gate.one_off(self.held, entry, ["run", "--rm", "--name", entry.name, "--label", entry.label, "img", self.OWNER, "/w"], timeout=5)
        self.assertTrue(chown.passed)
        self.assertTrue(self.held.owns(entry))
        self.assertFalse(local_secrets.volume_owner_given(self.record, chown, self.volume, self.OWNER))


if __name__ == "__main__":
    unittest.main()
