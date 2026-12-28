"""Every merge, tag, registry settlement and gated pass of the six file-owner runners goes through one gate (rule S9).

The runners stay untracked, so each test skips when its runner is not on this machine. Nessie, Docker and Spark are stand-ins.

The gate (``tests/fast/proven_gate.py``) issues the only proofs, and its entry points act only on them (``tests/fast/test_proven_gate_runtime.py``). One
static check is left here: the six runners reach those operations only through the gate. It proves where the calls are, not what they are given: the
evidence a runner hands the gate (a claim parsed from a job's reply, an exit read over SSH) can still be wrong. Each engine step and one-off of these
runners runs in the gate, and a gated runner that names no gated check fails here.

Failure modes covered here:

- A merge, tag, removal or registry settlement was added beside the gate, so a later round's check could be passed by code that acts anyway.
- A runner built a proof, read a private name of the gate or ran the tag module itself.
- A gated check was recorded as passed with a bool, or a check whose verdict reads a gate's answer was not gated.
- A check withheld the ownership of a branch, and the code after it read the job's output again, passed its checks, merged the branch and tagged it.
- The job's created line followed by its planned failure said twice, a blank line or an undeclared line confirmed the branch, so the cleanup deleted it.
- A side job whose name was taken (the fixed conflict line on its error output) beside a reply that named the branch at its head gave the run the branch,
  so the cleanup deleted a branch that the run never made.
- Round 12: two endings (the planned failure and then the end row or a declared end line) or a refusal beside a success document were taken as one
  answer; a merge reply with the old hash of main was taken as the merge, so a tag followed it and the retention write's branch was deleted; a failed
  merge check in ``stack_nessie`` was followed by its tags; a late line after the end row was read past; a namespace named
  like a stand-in table, or one dotted key component, was credited as the table.
- Round 13 (rule S10): a pending merge was turned into an empty head that later checks used ("rerun reconciles", a later write, a listing at an empty
  hash) and its failure was not recorded; a merge whose answer was the target's unchanged head counted because it differed from a stale expected hash; a
  contradictory ``RESULT`` line on the error output after the end row was not read.
- Round 16: a one-off launched beside the gate (``admitted_launch.settled_one_off``) or a volume owner built beside it; a gated runner with no gated name was
  skipped, so the Bronze decode run's engine exits credited its setup.
- Round 17: a check whose verdict read the standard output or the error output of an engine step that the gate ran was not found ungated.
"""

from __future__ import annotations

import ast
import json
import tempfile
import unittest
from collections.abc import Iterator
from functools import partial
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from spark.jobs import catalog_proof as catalog_job
from tests.e2e.run_record import ROOT
from tests.fast import proven_gate, run_data, run_minimal, run_registry
from tests.fast import test_runner_owned_removal as owned_removal
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.host_nessie_stand_in import HostNessie
from tests.fast.memory_nessie import MemoryNessie
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import inspect_reply

E2E = ROOT / "tests" / "e2e"
# The five file-owner runners and the retention run's helper, whose start and finalizer act for ``snapshot_retention``.
RUNNERS = ("catalog_proof", "snapshot_retention", "bronze_decode", "bronze_clinical_lab", "stack_nessie", "retention_stack")
GATE_MODULE = "tests.fast.proven_gate"
# The calls that merge, tag, remove or settle what the run made or owns. Only the gate module calls them.
GATED_CALLS = frozenset(
    {"merge", "merge_into", "create_tag", "create_reference", "remove", "delete_reference", "delete_object", "delete_topic"}
    | {"confirm", "created", "end_creation", "one_off_returned"}
    # The shared launchers take the one-off's exit from a callable that the runner gives (``proven_gate.one_off`` runs the command itself).
    | {"settled_one_off", "launched_one_off", "launch_one_off", "launch_deployed_one_off"}
)
# What the gate builds itself: a runner may build a result that proves nothing (a claim, a refusal), never one of these.
GATE_BUILT = frozenset({"Confirmed", "Kept", "Engine", "Owner", "Restarted"})
PROVING_STATES = frozenset({"OWNED"})
TAG_MODULE = "scripts.stack.tags"
# The functions of the tag module that make a tag or its record. A runner may import its reading helpers only.
TAG_WRITERS = frozenset(
    {"main", "tag_run", "tag_and_record", "create_tag", "post_tag", "prepare_tag", "write_version_record", "publish_record", "stage_record"}
)
SPARK_WARNING = "WARN NativeCodeLoader: a warning of Spark\n"
# The rows of the result table that the catalog job's error output holds: the one that says it made its branch, the end of a command that finished, Nessie's
# refusal of the branch, the planned failure and two other ends of the job.
CREATED, ENDED = results.line("catalog_proof_branch_created"), results.line("exited_0")
CONFLICT, PLANNED = results.line("catalog_proof_nessie_refused_the_branch"), results.line("planned_failure_after_the_write")
TIMEOUT, CATALOG_ERROR = results.line("catalog_proof_timeout"), results.line("catalog_proof_catalog_error")


def runner_sources() -> Iterator[tuple[str, ast.Module, ModuleType]]:
    for name in RUNNERS:
        path = E2E / f"{name}.py"
        if path.is_file():
            yield name, ast.parse(path.read_text()), import_runner(name)


def gate_aliases(tree: ast.Module) -> set[str]:
    """The names a module binds to the gate module."""
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "tests.fast":
            names |= {alias.asname or alias.name for alias in node.names if alias.name == "proven_gate"}
        if isinstance(node, ast.Import):
            names |= {alias.asname or alias.name for alias in node.names if alias.name == GATE_MODULE}
    return names


def on_gate(node: ast.expr, aliases: set[str]) -> bool:
    return isinstance(node, ast.Name) and node.id in aliases


def case_name(node: ast.expr | None, module: ModuleType) -> str | None:
    """The check name that ``node`` gives: a text, or a module constant of the runner. None when it is computed."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name) and isinstance(getattr(module, node.id, None), str):
        return str(getattr(module, node.id))
    return None


def verdict(node: ast.Call) -> ast.expr | None:
    """The verdict argument of a ``check`` call: its fourth argument or ``passed``."""
    if len(node.args) > 3:
        return node.args[3]
    return next((item.value for item in node.keywords if item.arg == "passed"), None)


def beside_gate(tree: ast.Module, module: ModuleType) -> list[tuple[int, str]]:
    """The one static check: each place where a runner merges, tags, removes or settles beside the gate, builds what only the gate builds, reads a private
    name of the gate, reaches the tag module's writers, makes a record without its gated names, or passes a gated check with anything but ``False``.
    A runner with no gated names is a finding itself."""
    aliases = gate_aliases(tree)
    gated = set(getattr(module, "GATED_CHECKS", {}))
    # A gated runner names its gated checks: with none, each of its checks would pass on a bool (round 15 High 4).
    found: list[tuple[int, str]] = [] if gated else [(0, "no gated names")]
    # A docstring may name the tag module's helpers; only a text that code uses can run it.
    documents = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in GATED_CALLS and not on_gate(node.func.value, aliases):
            found.append((node.lineno, node.func.attr))
        if isinstance(node, ast.Attribute) and on_gate(node.value, aliases) and node.attr.startswith("_"):
            found.append((node.lineno, f"private {node.attr}"))
        if isinstance(node, ast.Attribute) and node.attr in PROVING_STATES:
            found.append((node.lineno, f"builds {node.attr}"))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in GATE_BUILT:
            found.append((node.lineno, f"builds {node.func.attr}"))
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and TAG_MODULE in node.value and id(node) not in documents:
            found.append((node.lineno, "tag module"))
        if isinstance(node, ast.ImportFrom) and node.module == TAG_MODULE:
            found.extend((node.lineno, f"tag writer {alias.name}") for alias in node.names if alias.name in TAG_WRITERS)
        if isinstance(node, ast.Import) and any(alias.name == TAG_MODULE for alias in node.names):
            found.append((node.lineno, "tag module"))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "MinimalRecord":
            given = next((item.value for item in node.keywords if item.arg == "gated"), None)
            if not (isinstance(given, ast.Name) and given.id == "GATED_CHECKS"):
                found.append((node.lineno, "record without gated names"))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "check" and node.args:
            given = verdict(node)
            if case_name(node.args[0], module) in gated and not (isinstance(given, ast.Constant) and given.value is False):
                found.append((node.lineno, "gated check passed beside the gate"))
    return found


def names_gate_type(annotation: ast.expr | None, aliases: set[str]) -> bool:
    return annotation is not None and any(isinstance(item, ast.Attribute) and on_gate(item.value, aliases) for item in ast.walk(annotation))


def gate_returning(trees: list[ast.Module]) -> set[str]:
    """The functions of the runners whose return annotation names a type of the gate: a call of one of them gives what the gate answered."""
    names = set()
    for tree in trees:
        aliases = gate_aliases(tree)
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and names_gate_type(node.returns, aliases):
                names.add(node.name)
    return names


def own_nodes(function: ast.AST) -> Iterator[ast.AST]:
    """The nodes of ``function``'s own body, without the bodies of the functions defined in it (their lambdas are its own)."""
    stack = list(ast.iter_child_nodes(function))
    while stack:
        node = stack.pop()
        yield node
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            stack.extend(ast.iter_child_nodes(node))


# What a check reads of a proof: whether it passed or is owned, the head it holds, the document an owned answer proved, the kept branch, the tag the gate
# read back, and the exit and both output streams that the engine gave. A claim's own state and closing line are the runner's evidence, which a refusal
# check reads.
PROOF_READS = frozenset({"owned", "passed", "head", "document", "kept", "tag", "code", "out", "err"})


def is_answer(node: ast.AST, answers: set[str], aliases: set[str], returning: set[str]) -> bool:
    """Whether ``node`` gives what the gate answered, whole: a call of the gate or of a runner function that gives a gate type, or a name bound to one."""
    if isinstance(node, ast.Name):
        return node.id in answers
    if isinstance(node, (ast.Subscript, ast.Starred)):
        return is_answer(node.value, answers, aliases, returning)
    if isinstance(node, (ast.Tuple, ast.List)):
        return any(is_answer(item, answers, aliases, returning) for item in node.elts)
    if isinstance(node, ast.Call):
        called = node.func
        if isinstance(called, ast.Attribute):
            return on_gate(called.value, aliases) or called.attr in returning
        return isinstance(called, ast.Name) and called.id in returning
    return False


def reads_proof(node: ast.AST, answers: set[str], derived: set[str], aliases: set[str], returning: set[str]) -> bool:
    """Whether ``node`` reads a proof: one of ``PROOF_READS`` of an answer of the gate, a type test against what only the gate builds, the gate's keep
    decision (``gate.kept``, ``Registry.owns``) or a name bound from one of them."""
    for item in ast.walk(node):
        if isinstance(item, ast.Name) and item.id in derived:
            return True
        if isinstance(item, ast.Attribute) and item.attr in PROOF_READS and is_answer(item.value, answers, aliases, returning):
            return True
        if isinstance(item, ast.Attribute) and item.attr in GATE_BUILT and on_gate(item.value, aliases):
            return True
        called = item.func if isinstance(item, ast.Call) else None
        if isinstance(called, ast.Attribute) and (called.attr == "owns" or (called.attr == "kept" and on_gate(called.value, aliases))):
            return True
    return False


def bound_names(target: ast.AST) -> set[str]:
    return {item.id for item in ast.walk(target) if isinstance(item, ast.Name)}


def ungated_answers(tree: ast.Module, module: ModuleType, returning: set[str]) -> list[tuple[int, str]]:
    """The derivation of the gated names. In each function, a name is an answer of the gate when it is bound to one whole (a call of the gate, of a runner
    function whose return annotation names a gate type, a parameter annotated with one, or an unpacking of one), and a name is derived when its value
    reads a proof (``reads_proof``); both are followed through assignments, loops and ``with`` and into the functions defined inside. A ``check`` whose
    verdict reads a proof is a check that the gate must hold, so it is found, and a ``proved`` call must name a gated check. Values that cross a function
    boundary other than by a gate type annotation, attributes of objects other than answers, and engine exits read outside ``gate.engine`` are not
    followed."""
    aliases = gate_aliases(tree)
    gated = set(getattr(module, "GATED_CHECKS", {}))
    found: list[tuple[int, str]] = []

    def scope(function: ast.AST, inherited: tuple[set[str], set[str]]) -> None:
        answers, derived = set(inherited[0]), set(inherited[1])
        arguments = getattr(function, "args", None)
        if arguments is not None:
            for argument in [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs]:
                if names_gate_type(argument.annotation, aliases):
                    answers.add(argument.arg)
        nodes = list(own_nodes(function))
        changed = True
        while changed:
            changed = False
            for node in nodes:
                pairs: list[tuple[ast.AST, ast.AST]] = []
                if isinstance(node, ast.Assign):
                    pairs = [(target, node.value) for target in node.targets]
                elif isinstance(node, (ast.AnnAssign, ast.AugAssign, ast.NamedExpr)) and node.value is not None:
                    pairs = [(node.target, node.value)]
                elif isinstance(node, (ast.For, ast.comprehension)):
                    pairs = [(node.target, node.iter)]
                elif isinstance(node, ast.withitem) and node.optional_vars is not None:
                    pairs = [(node.optional_vars, node.context_expr)]
                for target, value in pairs:
                    names = bound_names(target)
                    if names - answers and is_answer(value, answers, aliases, returning):
                        answers |= names
                        changed = True
                    if names - derived and reads_proof(value, answers, derived, aliases, returning):
                        derived |= names
                        changed = True
        for node in nodes:
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.args:
                name = case_name(node.args[0], module)
                if node.func.attr == "check":
                    given = verdict(node)
                    if given is not None and reads_proof(given, answers, derived, aliases, returning):
                        found.append((node.lineno, f"check {name or 'of a computed name'} reads a proof"))
                if node.func.attr == "proved" and name not in gated:
                    found.append((node.lineno, f"proved {name or 'of a computed name'} is not gated"))
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                scope(node, (answers, derived))

    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            scope(node, (set(), set()))
        if isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    scope(item, (set(), set()))
    return found


class GateOnly(unittest.TestCase):
    """The one static check. It proves that the six runners merge, tag, remove, settle the registry and pass a gated check only through the gate, and that
    each record holds the runner's gated names. It does not prove that what a runner hands the gate is true (a claim parsed from a reply, an exit read
    over SSH), that ``GATED_CHECKS`` holds every check whose verdict depends on the gate beyond what ``GatedNames`` derives, or that an engine exit read
    outside ``gate.engine`` is credited only under a gated name."""

    PLANTS = (
        "from tests.fast import proven_gate as gate\n"
        "from scripts.stack.tags import paged, tag_and_record\n"
        "GATED_CHECKS = ('merge',)\n"
        "def steps(nessie, registry, entry, record, proven):\n"
        "    nessie.merge('a', 'main', 'h', 'm')\n"
        "    nessie.create_tag('t', 'h', 'main')\n"
        "    registry.confirm(entry, 'h')\n"
        "    registry.one_off_returned(entry, 0)\n"
        "    gate._issue(registry, proven)\n"
        "    gate.Proven(gate.State.OWNED, 'b', 'h')\n"
        "    gate.Confirmed('main', 'a', 'b', None)\n"
        "    run_command(PYTHON, ['-m', 'scripts.stack.tags', 'tag'])\n"
        "    record.check('merge', 'control', 't', True)\n"
        "    record.check('merge', 'control', 't', passed=proven.passed)\n"
        "    record.check('merge', 'control', 't', False)\n"
        "    gate.merge(nessie, registry, proven, 'main', 'm', failed=list)\n"
        "    run_minimal.MinimalRecord(feature='f', slug='s', rerun='r', sources=())\n"
        "    admitted_launch.settled_one_off(registry, entry, docker, lambda: 0)\n"
        "    gate.Owner('v', '185:185', None)\n"
    )

    def test_the_check_finds_each_round_14_plant_and_each_act_beside_the_gate(self) -> None:
        module = ModuleType("planted")
        module.GATED_CHECKS = ("merge",)  # type: ignore[attr-defined]
        found = sorted(beside_gate(ast.parse(self.PLANTS), module))
        expected = [
            (2, "tag writer tag_and_record"), (5, "merge"), (6, "create_tag"), (7, "confirm"), (8, "one_off_returned"), (9, "private _issue"),
            (10, "builds OWNED"), (11, "builds Confirmed"), (12, "tag module"), (13, "gated check passed beside the gate"),
            (14, "gated check passed beside the gate"), (17, "record without gated names"), (18, "settled_one_off"), (19, "builds Owner"),
        ]  # fmt: skip
        self.assertEqual(expected, found)

    def test_a_gated_runner_with_no_gated_names_fails(self) -> None:
        # Round 15 High 4: a runner with no ``GATED_CHECKS`` (or an empty one) was skipped, so its checks passed on bools.
        source = "def steps(record):\n    return run_minimal.MinimalRecord(feature='f', slug='s', rerun='r', sources=())\n"
        for label, declared in (("none", None), ("empty", {})):
            module = ModuleType("planted")
            if declared is not None:
                module.GATED_CHECKS = declared  # type: ignore[attr-defined]
            with self.subTest(label):
                self.assertEqual([(0, "no gated names"), (2, "record without gated names")], sorted(beside_gate(ast.parse(source), module)))

    def test_a_docstring_that_names_the_tag_module_s_reading_helpers_is_no_finding(self) -> None:
        source = 'def references(nessie):\n    """Every page (``scripts.stack.tags.paged``)."""\n    return paged(nessie)\n'
        module = ModuleType("planted")
        module.GATED_CHECKS = {"merge": ("merge",)}  # type: ignore[attr-defined]
        self.assertEqual([], beside_gate(ast.parse(source), module))

    def test_the_six_runners_act_only_through_the_gate(self) -> None:
        sources = list(runner_sources())
        if not sources:
            self.skipTest("the untracked runners are not on this machine")
        for name, tree, module in sources:
            with self.subTest(runner=name):
                self.assertEqual([], beside_gate(tree, module))


class GatedNames(unittest.TestCase):
    """Every check whose verdict reads what the gate answered (a merge, a tag, a branch head it owns, a keep decision or an engine exit it ran) is a gated
    check recorded through ``proved``. The derivation covers values bound in one function and the functions inside it, and calls of runner functions
    whose return annotation names a gate type. It does not follow other returns or attributes, and an engine exit read outside ``gate.engine`` is no
    answer of the gate."""

    SOURCE = (
        "from tests.fast import proven_gate as gate\n"
        "GATED_CHECKS = ('merge',)\n"
        "def made(registry) -> gate.Engine:\n"
        "    return gate.engine(registry, ['x'], timeout=1)\n"
        "def steps(nessie, registry, record, proven, entry, answer: gate.Proven):\n"
        "    merged = gate.merge(nessie, registry, proven, 'main', 'm', failed=list)\n"
        "    moved = isinstance(merged, gate.Confirmed)\n"
        "    record.check('listing', 'control', 't', moved and True)\n"
        "    record.proved('merge', 'control', 't', merged)\n"
        "    record.proved('tag', 'control', 't', merged)\n"
        "    built = made(registry)\n"
        "    record.check('image', 'setup', 't', built.code == 0)\n"
        "    record.check('kept', 'setup', 't', registry.owns(entry))\n"
        "    def later():\n"
        "        record.check('late', 'control', 't', bool(merged.head))\n"
        "    record.check('read', 'control', 't', nessie.reference('main').hash == 'h')\n"
        "    record.check('refusal', 'planted fault', 't', answer.closing == 'conflict')\n"
        "    result = dict(answer.document) if answer.owned else {}\n"
        "    record.check('reply', 'control', 't', result.get('rows') == 10)\n"
    )

    def test_the_derivation_finds_each_check_that_reads_a_proof(self) -> None:
        module = ModuleType("planted")
        module.GATED_CHECKS = ("merge",)  # type: ignore[attr-defined]
        tree = ast.parse(self.SOURCE)
        found = sorted(ungated_answers(tree, module, gate_returning([tree])))
        expected = [
            (8, "check listing reads a proof"), (10, "proved tag is not gated"), (12, "check image reads a proof"), (13, "check kept reads a proof"),
            (15, "check late reads a proof"), (19, "check reply reads a proof"),
        ]  # fmt: skip
        self.assertEqual(expected, found)

    def test_each_check_of_the_six_runners_that_reads_the_gate_s_answer_is_gated(self) -> None:
        sources = list(runner_sources())
        if not sources:
            self.skipTest("the untracked runners are not on this machine")
        returning = gate_returning([tree for _, tree, _ in sources])
        for name, tree, module in sources:
            with self.subTest(runner=name):
                self.assertEqual([], ungated_answers(tree, module, returning))


class OneOffSettlement(unittest.TestCase):
    """Round 12 High 2 part 2: a one-off's return on the live host settles its entry only through the gate."""

    def test_a_one_off_s_return_settles_its_entry_through_the_gate(self) -> None:
        # Round 18: no exit alone settles a one-off on the live host; the gate runs it over SSH and reads the engine's state of that container.
        self.assertFalse(hasattr(proven_gate, "settle_one_off"))
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_one_off_")))
        registry = run_registry.Registry(folder, "123abcd0")
        made, refused = (registry.add("container", f"c{number}_123abcd0") for number in range(2))
        for entry, shown in ((made, 0), (refused, 1)):
            engine = OneOffEngine(lambda _words, _stdin: (0, "", ""), shown=lambda _code, shown=shown: shown)  # type: ignore[misc]
            with mock.patch.object(proven_gate, "run_command", engine):
                proven_gate.one_off(registry, entry, ["run", "--rm", "--name", entry.name, "--label", entry.label, "image"], timeout=5, via=["ssh", "host"])
            self.assertTrue(all(engine.over_ssh))
        lost = registry.add("container", "c2_123abcd0")
        # The connection answers the reads of the name and is lost once the one-off starts: no later read is answered.
        cut = OneOffEngine(lambda _words, _stdin: (255, "", ""), other=lambda _words: (255, "", ""), remote_lost=255)
        with mock.patch.object(proven_gate, "run_command", cut):
            proven_gate.one_off(registry, lost, ["run", "--rm", "--name", lost.name, "--label", lost.label, "image"], timeout=5, via=["ssh", "host"])
        self.assertEqual((True, False, False, False), (registry.owns(made), registry.owns(refused), registry.owns(lost), registry.ended(lost)))


def catalog_reply(module: Any, branch: str, head: str, rows: int) -> str:
    reply = {
        "branch": branch, "branch_hash": head, "table": module.TABLE, "rows": rows, "memory_limit_mib": 1, "python_version": "3.14.0", "uid": 1,
        "snapshot_id": 31, "spark_version": "4.1.4", "jvm_max_heap_mib": 1,
    }  # fmt: skip
    return "RESULT " + json.dumps(reply) + "\n"


class CatalogMerge(unittest.TestCase):
    """High 1: a check that leaves ownership pending is never followed by a merge or a tag."""

    RUN_HEX = "123abcd0"

    def setUp(self) -> None:
        self.module = import_runner("catalog_proof")

    def first_write_then_merge(self, tail: str, middle: str = "", nessie: HostNessie | None = None) -> dict[str, bool]:
        module = self.module
        nessie = nessie or HostNessie()
        nessie.commit("main", nessie.head("main"), "seed", [module.put_namespace("catalog_proof")])
        before = nessie.head("main")
        record = run_minimal.MinimalRecord(feature="t", slug="catalog_proof", rerun="none", sources=(Path(str(module.__file__)),), gated=module.GATED_CHECKS)
        table_key = module.TABLE.split(".")

        def job(arguments: list[str], *_: Any) -> tuple[int, str, str, float]:
            branch, rows = arguments[arguments.index("--branch") + 1], int(arguments[arguments.index("--rows") + 1])
            if branch in nessie.references:
                return 1, "", CONFLICT, 0.1
            nessie.create_branch(branch, "main")
            content = {"type": "ICEBERG_TABLE", "metadataLocation": "file:/synthetic/m", "snapshotId": 31}
            nessie.commit(branch, nessie.head(branch), "write", [{"type": "PUT", "key": {"elements": table_key}, "content": content}])
            err = CREATED + middle + ENDED + tail
            return 0, catalog_reply(module, branch, nessie.head(branch), rows), err, 0.1

        def snapshot_at(at: str) -> int | None:
            return next((entry["content"]["snapshotId"] for entry in nessie.entries_at[at] if entry["name"]["elements"] == table_key), None)

        def read_branch(_branch: str, rows: int, at: str) -> tuple[int, str, str, float]:
            found = snapshot_at(at)
            return 0, "BRANCH " + json.dumps({"rows_match": found is not None and rows == 10, "snapshot_id": found}) + "\n", "", 0.1

        def query(sql: str) -> list[list[str]]:
            if sql.startswith("SHOW SCHEMAS"):
                return [["information_schema"], ["catalog_proof"]]
            if sql.startswith("SHOW TABLES"):
                return []
            raise module.TrinoError("synthetic missing table", error_name="TABLE_NOT_FOUND")

        stack = SimpleNamespace(job=job, spark_containers=list, read_branch=read_branch)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_catalog_")))
        registry = run_registry.Registry(folder, self.RUN_HEX)
        record.bind(registry)
        proof = module.Proof(stack, nessie, SimpleNamespace(query=query), record, registry, "main")
        proof.table_snapshot = lambda reference: snapshot_at(reference.partition("@")[2])
        result = proof.first_write()
        owned = registry.owns(proof.entries_by_name[proof.name("proof")])
        # The runner before the gate gave the reply as a dict and took the branch beside it; with the gate it gives what the answer proved.
        merged = (proof.merge_and_tag(result["branch"], result) if isinstance(result, dict) else proof.merge_and_tag(result)) if result else None
        return {
            "owned": owned,
            "merged": nessie.head("main") != before,
            "tagged": proof.name("proof_tag") in nessie.references,
            "passed": merged is not None and all(item.passed for item in record.observations),
        }

    def test_a_reply_beside_a_conflict_or_a_cut_line_after_the_end_row_is_never_merged_or_tagged(self) -> None:
        for label, tail in (
            ("a cut conflict line", CONFLICT.removesuffix("\n")),
            ("a whole conflict line", CONFLICT),
            ("a cut undeclared line", "unclassified follow-on"),
        ):
            with self.subTest(label):
                self.assertEqual({"owned": False, "merged": False, "tagged": False, "passed": False}, self.first_write_then_merge(tail))

    def test_a_line_that_is_no_row_beside_the_rows_of_the_job_is_never_merged_or_tagged(self) -> None:
        # The job writes only rows of the result table on its error output, so a line of Spark before or after its end row is no whole answer.
        for label, middle, tail in (
            ("a line of Spark between the rows", SPARK_WARNING, ""),
            ("a line of Spark after the end row", "", SPARK_WARNING),
            ("a blank line after the end row", "", "\n"),
        ):
            with self.subTest(label):
                self.assertEqual({"owned": False, "merged": False, "tagged": False, "passed": False}, self.first_write_then_merge(tail, middle))

    def test_a_reply_beside_an_error_output_closed_by_the_end_row_is_merged_and_tagged(self) -> None:
        self.assertEqual({"owned": True, "merged": True, "tagged": True, "passed": True}, self.first_write_then_merge(""))


class CatalogEndings(unittest.TestCase):
    """High 2: exactly one closing line from the declared set, and nothing after it."""

    def references(self) -> Any:
        """The stand-in Nessie and job of the owned-removal cases, made new for each case."""
        probe = owned_removal.CatalogProofReferences()
        probe.setUp()
        self.addCleanup(probe.doCleanups)
        return probe

    def test_an_ending_said_twice_or_followed_by_any_line_gives_no_ownership_and_the_branch_is_kept(self) -> None:
        for label, tail in (
            ("the planned failure said twice", "{planned}{planned}"),
            ("the planned failure then a blank line", "{planned}\n"),
            ("the planned failure then an undeclared line", "{planned}unclassified follow-on\n"),
            ("a declared end line then a blank line", TIMEOUT + "\n"),
            ("a line of Spark then the planned failure", SPARK_WARNING + "{planned}"),
        ):
            with self.subTest(label):
                probe = self.references()
                proof = probe.proof(probe.made_by_the_job(1, tail=tail.format(planned=PLANNED)))
                proof.run_job(probe.BRANCH, 7)
                held = probe.nessie.reference(probe.BRANCH).hash
                self.assertFalse(proof.registry.owns(proof.entries_by_name[probe.BRANCH]))
                self.assertFalse(probe.finished(proof))
                self.assertEqual(held, probe.head(probe.BRANCH))

    def test_the_planned_failure_said_once_as_the_last_line_deletes_the_branch(self) -> None:
        probe = self.references()
        proof = probe.proof(probe.made_by_the_job(1, tail=PLANNED))
        proof.run_job(probe.BRANCH, 7)
        self.assertTrue(probe.finished(proof))
        self.assertNotIn(probe.BRANCH, probe.nessie.references)


class RetentionSide(unittest.TestCase):
    """High 3: a creation refusal never gives the run the side branch, whatever the reply names."""

    RUN_HEX = "123abcd0"

    def side_case(self, taken: bool, tag_b: str = "") -> dict[str, bool]:
        catalog = import_runner("catalog_proof")
        retention = import_runner("snapshot_retention")
        nessie = HostNessie()
        record = run_minimal.MinimalRecord(
            feature="t", slug="snapshot_retention", rerun="none", sources=(Path(str(retention.__file__)),), gated=retention.GATED_CHECKS
        )
        subject = retention.Retention.__new__(retention.Retention)
        subject.nessie, subject.record, subject.suffix = nessie, record, self.RUN_HEX
        subject.run_a, subject.run_b = f"a{self.RUN_HEX}", f"b{self.RUN_HEX}"
        subject.entries = {}
        side = f"unmerged_{self.RUN_HEX}"
        nessie.commit("main", nessie.head("main"), "seed", [catalog.put_namespace("demo")])
        if taken:
            nessie.create_branch(side, "main")
            nessie.commit(side, nessie.head(side), "prior", [catalog.put_namespace("prior")])

        def job(arguments: list[str]) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            if taken:
                err = CONFLICT
            else:
                nessie.create_branch(branch, "main")
                nessie.commit(branch, nessie.head(branch), "write", [catalog.put_namespace("side_new")])
                err = CREATED + ENDED
            return 0, catalog_reply(catalog, branch, nessie.head(branch), 5), err, 0.1

        def write(rows: int) -> tuple[proven_gate.Merged, dict[str, int]]:
            # The workload's write: a commit on a branch of the run, merged into main through the gate, whose confirmed merge the tag command takes.
            branch = f"write_{rows}_{self.RUN_HEX}"
            nessie.create_branch(branch, "main")
            operations = [catalog.put_namespace("demo", f"n{rows}")]
            written = proven_gate.commit(nessie, subject.registry, branch, nessie.head(branch), "write", operations)[0]
            return proven_gate.merge(nessie, subject.registry, written, "main", "merge", failed=list), {"snapshot_id": rows}

        def tag_command(_program: str, arguments: list[str], **_options: object) -> SimpleNamespace:
            def given(flag: str) -> str | None:
                return arguments[arguments.index(flag) + 1] if flag in arguments else None

            code, out, err = tag_step(str(given("--run-id")), str(given("--hash")), Path(str(given("--run-folder"))), given("--trunk"))
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        def tag_step(run_id: str, value: str, folder: Path, trunk: str | None = None) -> tuple[int, str, str]:
            name = f"run-{run_id}"
            if trunk:
                return 1, "", results.line("the_trunk_argument_is_not_nessie")
            if run_id in (subject.run_a + "x", subject.run_a + "u"):
                return 1, "", results.line("hash_not_on_trunk")
            if run_id == subject.run_a + "r" or name in nessie.references and value != nessie.head(name):
                return 1, "", results.line("record_other_run")
            word = "unchanged"
            if name not in nessie.references:
                word = "tagged"
                if run_id == subject.run_b and tag_b == "a branch":
                    nessie.create_branch(name, "main")
                else:
                    nessie.create_tag(name, value, "main")
                folder.mkdir()
                rows = retention.ROW_COUNTS[run_id == subject.run_b]
                (folder / "data_version.json").write_text(json.dumps({"tag": name, "hash": value, "tables": [{"snapshot_id": rows, "table": retention.TABLE}]}))
            tail = "unclassified follow-on\n" if run_id == subject.run_b and tag_b == "a trailing line" else ""
            return 0, f"{word}: {name} is at {value} with 1 tables, recorded in {folder / 'data_version.json'}\n{tail}", ENDED

        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_side_")))
        subject.scratch = folder
        subject.registry = run_registry.Registry(folder, self.RUN_HEX)
        record.bind(subject.registry)
        subject.stack, subject.env = SimpleNamespace(job=job), SimpleNamespace(nessie_port=1)
        subject.write = write
        with mock.patch.object(proven_gate, "run_command", tag_command):
            prepared = subject.workload_and_tags()
        checks = {item.case: item.passed for item in record.observations}
        return {
            "next cases prepared": bool(prepared),
            "side check passed": checks["a commit that exists only on an unmerged branch"],
            "side deleted": any(method == "DELETE" and f"/trees/{side}@" in url for method, url in nessie.calls),
            "side owned": subject.registry.owns(subject.entries[side]),
        }

    def test_a_reply_beside_the_conflict_line_gives_no_ownership_keeps_the_branch_and_fails_the_check(self) -> None:
        self.assertEqual({"next cases prepared": True, "side check passed": False, "side deleted": False, "side owned": False}, self.side_case(taken=True))

    def test_a_side_job_that_made_its_branch_and_closed_its_output_is_owned_and_removed(self) -> None:
        self.assertEqual({"next cases prepared": True, "side check passed": True, "side deleted": True, "side owned": True}, self.side_case(taken=False))

    def test_the_next_cases_are_not_prepared_without_a_verified_second_tag(self) -> None:
        # Medium 5: the second tag is a tag at run B's merged hash with the step's whole receipt, or the cases that read both tags do not run.
        for tag_b in ("a branch", "a trailing line"):
            with self.subTest(tag_b):
                self.assertFalse(self.side_case(taken=False, tag_b=tag_b)["next cases prepared"])


class StaleMergeReply(HostNessie):
    """Nessie that makes a merge and then answers with the target's hash from before it: ``wasApplied`` with a hash that is not the merged one."""

    def serve_merge(self, path: str, payload: bytes | None) -> tuple[int, bytes]:
        name, _ = self.split(path, "/history/merge")
        prior = self.head(name)
        super().serve_merge(path, payload)
        return self.answer(200, {"wasApplied": True, "resultantTargetHash": prior})


class UnmadeMerge(HostNessie):
    """Nessie that makes no merge and answers ``wasApplied`` with the target's unchanged hash."""

    def serve_merge(self, path: str, payload: bytes | None) -> tuple[int, bytes]:
        name, _ = self.split(path, "/history/merge")
        return self.answer(200, {"wasApplied": True, "resultantTargetHash": self.head(name)})


class RoundTwelveEndings(unittest.TestCase):
    """Round 12 High 1: exactly one ending from the declared set closes the job's error output; a second ending, on either stream, leaves the branch
    pending, so it is neither merged, tagged nor deleted."""

    def test_the_planned_failure_before_the_end_row_is_never_merged_or_tagged(self) -> None:
        probe = CatalogMerge()
        probe.setUp()
        self.addCleanup(probe.doCleanups)
        self.assertEqual({"owned": False, "merged": False, "tagged": False, "passed": False}, probe.first_write_then_merge("", middle=PLANNED))

    def test_the_planned_failure_and_a_declared_end_line_give_no_ownership_and_the_branch_is_kept(self) -> None:
        for code, end in ((124, TIMEOUT), (1, CATALOG_ERROR)):
            with self.subTest(end=end):
                probe = owned_removal.CatalogProofReferences()
                probe.setUp()
                self.addCleanup(probe.doCleanups)
                proof = probe.proof(probe.made_by_the_job(code, tail=PLANNED + end))
                proof.run_job(probe.BRANCH, 7)
                held = probe.head(probe.BRANCH)
                self.assertFalse(proof.registry.owns(proof.entries_by_name[probe.BRANCH]))
                self.assertFalse(probe.finished(proof))
                self.assertEqual(held, probe.head(probe.BRANCH))

    def test_a_refusal_beside_a_success_document_is_no_proved_refusal(self) -> None:
        probe = owned_removal.CatalogProofReferences()
        probe.setUp()
        self.addCleanup(probe.doCleanups)
        result = {"branch_hash": probe.another_runs_branch()}
        stdout, stderr = probe.proof_reply(), CONFLICT
        proof = probe.proof(lambda *_: (1, stdout, stderr, 0.1))
        proof.second_job(probe.BRANCH, result)
        self.assertFalse(proof.record.observations[-1].passed)


class RoundTwelveLateShutdown(unittest.TestCase):
    """Round 12 Medium 4, in the forms of the result table: the job's reply counts only beside an error output that is its created row and then the row of a
    command that finished. A late ending (the planned failure or a row of the job), and a late line that is no row, a line of Spark too, leave the branch
    pending."""

    def answer(self, late: str) -> Any:
        from contextlib import redirect_stderr, redirect_stdout
        from io import StringIO
        from unittest import mock

        probe = import_runner("catalog_proof")
        stdout, stderr = StringIO(), StringIO()
        nessie = HostNessie()
        nessie.commit("main", nessie.head("main"), "seed", [probe.put_namespace("catalog_proof")])
        wrote = {"snapshot_id": 1, "spark_version": "4.1.4", "jvm_max_heap_mib": 1}
        with (
            redirect_stdout(stdout),
            redirect_stderr(stderr),
            mock.patch.object(catalog_job, "start_deadline"),
            mock.patch.object(catalog_job, "NessieClient", return_value=nessie),
            mock.patch.object(catalog_job, "required_environment", return_value="http://loopback.invalid"),
            mock.patch.object(catalog_job, "write_table", return_value=wrote),
            mock.patch.object(catalog_job, "read_memory_limit_mib", return_value=1),
        ):
            code = catalog_job.main(["--branch", "synthetic", "--rows", "5"])
        self.assertEqual(0, code)
        return probe.job_answer(code, stdout.getvalue(), stderr.getvalue() + ENDED + late, "synthetic", 5).state

    def test_a_late_line_of_spark_after_the_end_row_leaves_the_branch_pending(self) -> None:
        # The receipt is the runner's claim: the gate owns the branch only at the head that its own read finds (``proven_gate.held``).
        self.assertIs(proven_gate.State.CLAIMED, self.answer(""))
        self.assertIs(proven_gate.State.PENDING, self.answer("WARN synthetic gateway teardown\n"))

    def test_a_late_ending_after_the_end_row_leaves_the_branch_pending(self) -> None:
        for late in (PLANNED, TIMEOUT, ENDED):
            with self.subTest(late=late):
                self.assertIs(proven_gate.State.PENDING, self.answer(late))

    def test_a_cut_late_line_leaves_the_branch_pending(self) -> None:
        self.assertIs(proven_gate.State.PENDING, self.answer("WARN synthetic cut"))


class RoundTwelveConfirmedMerge(unittest.TestCase):
    """Round 12 High 2 part 1: a merge counts only when one read right after it finds the target moved to the hash that the merge answered; every tag
    and removal that depends on it needs that confirmed merge."""

    def test_the_catalog_proof_tags_no_merge_whose_reply_is_not_main_s_new_hash(self) -> None:
        probe = CatalogMerge()
        probe.setUp()
        self.addCleanup(probe.doCleanups)
        self.assertEqual({"owned": True, "merged": True, "tagged": False, "passed": False}, probe.first_write_then_merge("", nessie=StaleMergeReply()))

    def test_retention_keeps_the_branch_that_holds_the_write_when_the_merge_is_not_confirmed(self) -> None:
        retention = import_runner("snapshot_retention")
        subject = retention.Retention.__new__(retention.Retention)
        nessie = UnmadeMerge()
        nessie.commit("main", nessie.head("main"), "seed", [retention.proof.put_namespace("catalog_proof")])
        before = nessie.head("main")
        subject.nessie, subject.suffix, subject.entries, subject.snapshots, subject.merged = nessie, "123abcd0", {}, {}, {}
        subject.record = run_minimal.MinimalRecord(
            feature="t", slug="snapshot_retention", rerun="none", sources=(Path(str(retention.__file__)),), gated=retention.GATED_CHECKS
        )
        subject.kept = []
        branch = f"proof_10_{subject.suffix}"

        def job(arguments: list[str]) -> tuple[int, str, str, float]:
            requested = arguments[arguments.index("--branch") + 1]
            nessie.create_branch(requested, "main")
            nessie.commit(requested, nessie.head(requested), "write", [retention.proof.put_namespace("new_entry")])
            return 0, catalog_reply(retention.proof, requested, nessie.head(requested), 10), CREATED + ENDED, 1.0

        subject.stack = SimpleNamespace(job=job)
        subject.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_retention_"))), subject.suffix)
        with self.assertRaises(RuntimeError):
            subject.write(10)
        self.assertEqual(before, nessie.head("main"))
        self.assertIn(branch, nessie.references)
        self.assertNotIn(10, subject.merged)

    def test_stack_nessie_makes_no_tag_after_its_merge_check_fails(self) -> None:
        from tests.slow import test_runner_stack_services as stack_services

        fixture = stack_services.NessiePinnedEntries()
        self.addCleanup(fixture.doCleanups)
        missing = stack_services.PlantedListing("merged", lambda items: [item for item in items if item["type"] != "ICEBERG_TABLE"])
        observations = {item.case: item.passed for item in fixture.cases(missing, private=True).observations}
        self.assertFalse(observations["merge"])
        self.assertFalse(observations["tag on the merged hash"])
        self.assertEqual([], sorted(name for name in missing.references if name.startswith(("run_tag_", "late_tag_"))))


class RefusedMerge(HostNessie):
    """Nessie that refuses every merge with a conflict and makes none."""

    def serve_merge(self, path: str, payload: bytes | None) -> tuple[int, bytes]:
        return self.answer(409, {"status": 409, "reason": "Conflict", "message": "synthetic conflict", "errorCode": "REFERENCE_CONFLICT"})


RUN_HEX = "123abcd0"
SIDE = f"side_{RUN_HEX}"


def namespace(name: str) -> dict[str, Any]:
    return {"type": "PUT", "key": {"elements": [name]}, "content": {"type": "NAMESPACE"}}


def seeded(nessie: HostNessie, registry: run_registry.Registry) -> tuple[str, proven_gate.Proven]:
    """Main with two commits and the run's side branch with one write: main's first head, and the side's head that the gate owns."""
    nessie.commit("main", nessie.head("main"), "seed", [namespace("seed")])
    first = nessie.head("main")
    entry = registry.add("branch", SIDE)
    proven_gate.create_branch(nessie, registry, SIDE, "main", entry)
    side = proven_gate.commit(nessie, registry, SIDE, nessie.head(SIDE), "write", [namespace("n")], entry)[0]
    nessie.commit("main", nessie.head("main"), "later", [namespace("later")])
    return first, side


def run_registry_of(case: unittest.TestCase) -> run_registry.Registry:
    return run_registry.Registry(Path(case.enterContext(tempfile.TemporaryDirectory(prefix="gate_merge_"))), RUN_HEX)


def merge_of(nessie: Any, registry: run_registry.Registry, proven: object, failed: Any, **options: Any) -> Any:
    return proven_gate.merge(nessie, registry, proven, "main", "m", failed=failed, **options)


class RoundThirteenGate(unittest.TestCase):
    """Rule S10 and High 3: a merge answers a confirmed merge with a head or a pending one with none, recorded as a failed observation first; movement is
    judged from the target's actual head read right before the merge, never from the hash the caller expected."""

    def test_a_pending_merge_has_no_head_and_is_recorded_as_a_failure_first(self) -> None:
        for label, nessie_class, owned in (
            ("a stale reply", StaleMergeReply, True),
            ("no merge", UnmadeMerge, True),
            ("a refusal", RefusedMerge, True),
            ("a source that is not owned", HostNessie, False),
        ):
            with self.subTest(label):
                nessie = nessie_class()
                registry = run_registry_of(self)
                _, side = seeded(nessie, registry)
                before = nessie.head("main")
                failures: list[str] = []
                # A source that is not owned is the runner's own claim at the side's head, which the gate never read.
                source = side if owned else proven_gate.Proven(proven_gate.State.CLAIMED, SIDE, side.head)
                result = merge_of(nessie, registry, source, partial(failures.append, "failed"))
                self.assertIsInstance(result, proven_gate.Pending)
                self.assertEqual(["failed"], failures)
                for attribute in ("head", "hash", "passed", "owned", "state"):
                    self.assertFalse(hasattr(result, attribute), attribute)
                if nessie_class is not StaleMergeReply:
                    self.assertEqual(before, nessie.head("main"))

    def test_a_confirmed_merge_has_the_head_that_main_moved_to(self) -> None:
        nessie = HostNessie()
        registry = run_registry_of(self)
        _, side = seeded(nessie, registry)
        before = nessie.head("main")
        failures: list[str] = []
        result = merge_of(nessie, registry, side, partial(failures.append, "failed"))
        self.assertEqual("Confirmed", type(result).__name__)
        self.assertEqual((before, nessie.head("main"), []), (result.before, result.head, failures))

    def test_a_reply_of_main_s_unchanged_head_is_pending_whatever_hash_the_caller_expected(self) -> None:
        # High 3: the caller expects main's older head; Nessie answers main's actual head, which differs from it, and makes no merge.
        nessie = UnmadeMerge()
        registry = run_registry_of(self)
        first, side = seeded(nessie, registry)
        failures: list[str] = []
        result = merge_of(nessie, registry, side, partial(failures.append, "failed"), expected=first)
        self.assertEqual("Pending", type(result).__name__)
        self.assertEqual(["failed"], failures)


class StaleFromMerge(HostNessie):
    """Nessie whose merges from the ``number``-th on make nothing and answer the target's unchanged hash."""

    def __init__(self, number: int) -> None:
        super().__init__()
        self.number, self.merges = number, 0

    def serve_merge(self, path: str, payload: bytes | None) -> tuple[int, bytes]:
        self.merges += 1
        if self.merges < self.number:
            return super().serve_merge(path, payload)
        name, _ = self.split(path, "/history/merge")
        return self.answer(200, {"wasApplied": True, "resultantTargetHash": self.head(name)})


class RoundThirteenCallers(unittest.TestCase):
    """High 1: a pending merge is never turned into a head that a later check uses; its failure is recorded."""

    def test_bronze_clinical_lab_never_credits_rerun_reconciles_after_a_pending_merge(self) -> None:
        clinical = import_runner("bronze_clinical_lab")
        nessie = UnmadeMerge()
        nessie.commit("main", nessie.head("main"), "seed", [{"type": "PUT", "key": {"elements": ["raw_records"]}, "content": {"type": "NAMESPACE"}}])
        merged = nessie.head("main")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_rerun_")))
        registry = run_registry.Registry(folder, "123abcd0")
        record = run_minimal.MinimalRecord(feature="t", slug="clinical", rerun="none", sources=(Path(str(clinical.__file__)),), gated=clinical.GATED_CHECKS)
        record.bind(registry)
        first: dict[str, Any] = {"branch": "bronze_a", "result": {"branch_hash": "b" * 64, "tables": {}}}
        nessie.create_branch("bronze_a", "main")
        first["result"]["branch_hash"] = nessie.head("bronze_a")

        def edit(branch: str, _statements: list[str]) -> tuple[int, bool]:
            nessie.commit(branch, nessie.head(branch), "edit", [{"type": "PUT", "key": {"elements": ["moved"]}, "content": {"type": "NAMESPACE"}}])
            return 0, True

        def job(_kind: str, branch: str, *_: Any, **__: Any) -> tuple[int, dict[str, Any], float, str]:
            return (1 if branch == "bronze_a" else 0), {"codes": ["branch_conflict"]} if branch == "bronze_a" else {"tables": {}}, 0.1, branch

        stack = SimpleNamespace(claim=lambda name: registry.add("branch", name), job=job, edit=edit)
        run = clinical.Run(stack, nessie, SimpleNamespace(folder=folder), record, registry)
        with mock.patch.object(clinical, "same_source", return_value=True), mock.patch.object(clinical, "codes_are", return_value=True):
            run.rerun_and_drift(first, merged)
        checks = {item.case: item.passed for item in record.observations}
        self.assertFalse(checks.get("rerun reconciles", False))
        self.assertIn(False, checks.values())
        self.assertEqual(merged, nessie.head("main"))

    def test_the_catalog_s_later_write_records_a_pending_merge_as_a_failure_and_credits_nothing(self) -> None:
        from tests.fast import test_runner_catalog_host_cases as host_cases
        from tests.fast import test_runner_verified_merges as verified_merges

        module = host_cases.runner()
        nessie = UnmadeMerge()
        trunk = host_cases.TRUNK
        module.start_private_trunk(host_cases.proof_of(module, host_cases.Stack(), host_cases.HostTrino(), nessie, trunk=trunk))

        def jobs(arguments: list[str], environment: dict[str, str] | None) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            made = nessie.create_branch(branch, trunk)
            nessie.commit(branch, made.hash, "write", [module.put_namespace("x", branch)])
            written = nessie.reference(branch).hash
            return 0, "RESULT " + json.dumps(verified_merges.job_reply(branch, 25, 22, {"branch_hash": written})) + "\n", CREATED + ENDED, 1.0

        stack = host_cases.Stack(jobs)
        vars(stack)["read_branch"] = lambda *_: (0, 'BRANCH {"rows_match": true, "snapshot_id": 22}\n', "", 1.0)
        proof = host_cases.proof_of(module, stack, host_cases.HostTrino(rows=10), nessie, trunk=trunk)
        proof.merged_hash = "1" * 64
        proof.table_snapshot = lambda reference: 22
        proof.trino_snapshot = lambda catalog: 7
        before = nessie.head(trunk)
        proof.later_write({"rows": 10, "snapshot_id": 7})
        checks = {item.case: item.passed for item in proof.record.observations}
        self.assertFalse(checks.get("a later write to the trunk", False))
        self.assertIn(False, checks.values())
        self.assertEqual(before, nessie.head(trunk))

    def test_stack_nessie_lists_no_entries_at_an_empty_hash_and_records_each_pending_merge(self) -> None:
        from tests.slow import test_runner_stack_services as stack_services

        class Pending(MemoryNessie):
            """The run's first merge (of its branch) is made; every later merge makes nothing and answers the target's unchanged hash."""

            merges = 0

            def merge_into(self, target: str, expected: str, source: str, message: str = "") -> dict[str, Any]:
                self.merges += 1
                if self.merges == 1:
                    reply: dict[str, Any] = super().merge_into(target, expected, source, message)
                    return reply
                return {"wasApplied": True, "resultantTargetHash": self.references[target][1]}

        fixture = stack_services.NessiePinnedEntries()
        self.addCleanup(fixture.doCleanups)
        nessie = Pending()
        checks = {item.case: item.passed for item in fixture.cases(nessie, private=True).observations}
        self.assertEqual([], [asked for asked in nessie.asked if asked.endswith("@")])
        self.assertIs(False, checks.get("merge naming the trunk's own hash"))
        self.assertIs(False, checks.get("merge with a stale hash for a key that did not change"))


class RoundThirteenKeptVolumes(unittest.TestCase):
    """Medium 4: a write whose merge is pending keeps its branch, and the finalizer keeps the catalog and warehouse volumes that hold it and reports them as
    kept, so the branch is never lost in silence."""

    RUN_HEX = "123abcd0"

    def test_a_pending_merge_of_a_write_lists_its_branch_as_kept_and_records_the_failure(self) -> None:
        retention = import_runner("snapshot_retention")
        subject = retention.Retention.__new__(retention.Retention)
        nessie = UnmadeMerge()
        nessie.commit("main", nessie.head("main"), "seed", [retention.proof.put_namespace("catalog_proof")])
        record = run_minimal.MinimalRecord(
            feature="t", slug="snapshot_retention", rerun="none", sources=(Path(str(retention.__file__)),), gated=retention.GATED_CHECKS
        )
        subject.nessie, subject.record, subject.suffix, subject.entries, subject.snapshots, subject.merged = nessie, record, self.RUN_HEX, {}, {}, {}
        subject.kept = []

        def job(arguments: list[str]) -> tuple[int, str, str, float]:
            requested = arguments[arguments.index("--branch") + 1]
            nessie.create_branch(requested, "main")
            nessie.commit(requested, nessie.head(requested), "write", [retention.proof.put_namespace("new_entry")])
            return 0, catalog_reply(retention.proof, requested, nessie.head(requested), 10), CREATED + ENDED, 1.0

        subject.stack = SimpleNamespace(job=job)
        subject.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_kept_"))), subject.suffix)
        with self.assertRaises(RuntimeError):
            subject.write(10)
        self.assertEqual([f"proof_10_{self.RUN_HEX}"], [merge.kept.name for merge in subject.kept])
        self.assertEqual([False], [item.passed for item in record.observations])

    def test_the_finalizer_keeps_the_volumes_that_hold_a_kept_branch_and_reports_them(self) -> None:
        stack = import_runner("retention_stack")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_volumes_")))
        registry = run_registry.Registry(folder, self.RUN_HEX)
        project = stack.project_of(self.RUN_HEX)
        holding = [registry.add("volume", f"{project}_{name}") for name in (stack.proof.CATALOG_VOLUME, stack.proof.WAREHOUSE_VOLUME)]
        record = run_minimal.MinimalRecord(feature="t", slug="snapshot_retention", rerun="none", sources=(Path(str(stack.__file__)),), gated=stack.GATED_CHECKS)
        run = SimpleNamespace(token=self.RUN_HEX, registry=registry, record=record)
        # A pending merge of the run's own branch, which the gate read back at its head (``Pending.kept``).
        nessie = UnmadeMerge()
        _, side = seeded(nessie, registry)
        pending = merge_of(nessie, registry, side, list)
        self.assertIsNotNone(pending.kept)
        for label, given, expected_keep, expected_cases in (("a pending merge", [pending], holding, [False]), ("none", [], [], [])):
            # Round 14: the kept case reads the engine after the removal; this engine answers no read, so nothing is shown as kept.
            unread = mock.patch.object(run_registry, "local_docker", return_value=lambda words: (1, ""))
            with self.subTest(label), unread, mock.patch.object(stack.run_minimal, "remove_registered") as removal:
                record.observations.clear()
                stack.remove_run_project(run, SimpleNamespace(), given)
                self.assertEqual(expected_keep, list(removal.call_args.kwargs.get("keep", ())))
                self.assertEqual(expected_cases, [item.passed for item in record.observations])


class RoundThirteenResultLines(unittest.TestCase):
    """High 2: a second ``RESULT`` line on either stream leaves the branch pending."""

    def answer(self, extra_out: str, extra_err: str) -> Any:
        module = import_runner("catalog_proof")
        branch, head = "synthetic_123abcd0", "c" * 64
        out = catalog_reply(module, branch, head, 5)
        return module.job_answer(0, out + extra_out, CREATED + ENDED + extra_err, branch, 5).state

    def test_a_contradictory_result_line_on_the_error_output_leaves_the_branch_pending(self) -> None:
        module = import_runner("catalog_proof")
        other = catalog_reply(module, "synthetic_123abcd0", "d" * 64, 5)
        self.assertIs(proven_gate.State.CLAIMED, self.answer("", ""))
        self.assertIs(proven_gate.State.PENDING, self.answer("", other))
        self.assertIs(proven_gate.State.PENDING, self.answer("", "RESULT {}\n"))

    def test_a_second_result_line_on_the_standard_output_leaves_the_branch_pending(self) -> None:
        module = import_runner("catalog_proof")
        self.assertIs(proven_gate.State.PENDING, self.answer(catalog_reply(module, "synthetic_123abcd0", "d" * 64, 5), ""))


class JobAnswers(unittest.TestCase):
    """What each end of the proof job proves of its branch, from the exit code and the two whole streams together (``catalog_proof.job_answer``)."""

    def test_each_end_of_the_job_gives_its_one_state(self) -> None:
        module, state = import_runner("catalog_proof"), proven_gate.State
        branch = "synthetic_123abcd0"
        whole = catalog_reply(module, branch, "c" * 64, 5)
        for label, code, out, err, expected in (
            ("the receipt after the created row", 0, whole, CREATED + ENDED, state.CLAIMED),
            ("a declared failure after the created row", 1, "", CREATED + PLANNED, state.CLAIMED),
            ("the row of the exit after the created row", 1, "", CREATED + results.line("exited_1"), state.CLAIMED),
            ("a refusal of the branch after the created row", 1, "", CREATED + CONFLICT, state.PENDING),
            ("the created row said twice", 1, "", CREATED + CREATED + PLANNED, state.PENDING),
            ("the created row with no ending", 1, "", CREATED, state.PENDING),
            ("a failure beside a standard output", 1, whole, CREATED + PLANNED, state.PENDING),
            ("a lost answer", 255, "", CREATED + PLANNED, state.PENDING),
            ("a refusal alone", 1, "", CONFLICT, state.REFUSED),
            ("exit 0 with no created row", 0, whole, ENDED, state.UNPROVED),
            ("exit 0 with nothing on the error output", 0, whole, "", state.UNPROVED),
            ("exit 0 with a receipt of other rows", 0, catalog_reply(module, branch, "c" * 64, 6), CREATED + ENDED, state.UNPROVED),
            ("exit 0 with a line that is no row", 0, whole, CREATED + "WARN synthetic\n" + ENDED, state.PENDING),
        ):
            with self.subTest(label):
                self.assertIs(expected, module.job_answer(code, out, err, branch, 5).state)


class RoundTwelveStandIn(unittest.TestCase):
    """Round 12 Medium 3: the stand-in's branch is credited only with both Iceberg tables under their exact two-component keys in the checked listing."""

    def stand_in(self, lab_kind: str, whole_key: bool = True) -> dict[str, bool]:
        clinical = import_runner("bronze_clinical_lab")
        nessie = HostNessie()
        nessie.commit("main", nessie.head("main"), "seed", [{"type": "PUT", "key": {"elements": ["raw_records"]}, "content": {"type": "NAMESPACE"}}])
        first = nessie.head("main")

        def helper(_module: str, arguments: list[str], **_options: object) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            for name, kind in (("clinical_data", "ICEBERG_TABLE"), ("lab_data", lab_kind)):
                elements = ["raw_records", name] if whole_key or name == "clinical_data" else [f"raw_records.{name}"]
                content: dict[str, Any] = {"type": kind}
                if kind == "ICEBERG_TABLE":
                    content.update(metadataLocation="file:/synthetic/m", snapshotId=1)
                nessie.commit(branch, nessie.head(branch), "write", [{"type": "PUT", "key": {"elements": elements}, "content": content}])
            return 0, "wrote raw_records.clinical_data\nwrote raw_records.lab_data\n", "", 0.1

        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_clinical_")))
        registry = run_registry.Registry(folder, "123abcd0")
        record = run_minimal.MinimalRecord(feature="t", slug="clinical", rerun="none", sources=(Path(str(clinical.__file__)),), gated=clinical.GATED_CHECKS)
        record.bind(registry)
        stack = SimpleNamespace(claim=lambda name: registry.add("branch", name), container=helper, stalls=0)
        merged = clinical.Run(stack, nessie, SimpleNamespace(folder=folder), record, registry).stand_in()
        return {"merged": bool(merged) and nessie.head("main") != first, "passed": record.observations[-1].passed}

    def test_both_tables_under_their_two_component_keys_are_merged(self) -> None:
        self.assertEqual({"merged": True, "passed": True}, self.stand_in("ICEBERG_TABLE"))

    def test_a_namespace_or_a_one_component_dotted_key_is_never_credited(self) -> None:
        for label, kind, whole in (("a namespace named lab_data", "NAMESPACE", True), ("one dotted component", "ICEBERG_TABLE", False)):
            with self.subTest(label):
                self.assertEqual({"merged": False, "passed": False}, self.stand_in(kind, whole))


class RoundFourteenKeptVolumes(unittest.TestCase):
    """Round 14 Medium 1: the teardown records as kept only the holding volumes that the engine shows after the removal, and the read-back keeps the run's
    references with the kept catalog, so it passes when both volumes and the branch are kept as planned."""

    RUN_HEX = "deacaf12"

    def finalize(self, warehouse_there: bool) -> tuple[dict[str, object] | None, str]:
        retention = import_runner("snapshot_retention")
        stack = retention.rs
        catalog = UnmadeMerge()
        catalog.commit("main", catalog.head("main"), "seed", [retention.proof.put_namespace("catalog_proof")])
        # The run's own fixed texts, so that the record is in the minimal form and its cleanup answer is read.
        record = run_minimal.MinimalRecord(
            feature="tag and snapshot retention: tags, table maintenance and object expiration",
            slug="snapshot_retention",
            rerun=".venv/bin/python -m tests.e2e.snapshot_retention",
            sources=tuple(Path(str(module.__file__)) for module in (retention, stack, retention.proof)),
        )
        run_data.admit_no_case_tables(record)
        run = run_minimal.MinimalRun(record, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_kept_r14_"))), token=self.RUN_HEX)
        project = stack.project_of(run.token)
        holding = [f"{project}_{name}" for name in (stack.proof.CATALOG_VOLUME, stack.proof.WAREHOUSE_VOLUME)]
        present = set(holding)
        label = {run_registry.COMPOSE_LABEL: project}
        kept: list[str] = []

        def docker(words: list[str]) -> tuple[int, str]:
            if words[:2] == ["volume", "inspect"]:
                return (0, inspect_reply(words, label)) if words[-1] in present else (1, "")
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
            catalog.create_branch(branch, "main")
            catalog.commit(branch, catalog.head(branch), "write", [retention.proof.put_namespace("synthetic_write")])
            return (
                0,
                catalog_reply(retention.proof, branch, catalog.head(branch), 10),
                CREATED + ENDED,
                0.1,
            )

        def steps() -> None:
            for name in holding:
                run.registry.created(run.registry.add("volume", name, f"{run_registry.COMPOSE_LABEL}={project}"))
            environment = SimpleNamespace(stack=SimpleNamespace(job=job), nessie=catalog, trino=None, scratch=run.folder)
            try:
                retention.Retention(environment, record, run.registry, kept).write(10)
            finally:
                if not warehouse_there:
                    present.discard(holding[1])

        with mock.patch.object(run_registry, "local_docker", return_value=docker):
            run_minimal.minimal_run(run, steps, lambda done: stack.remove_run_project(run, done, kept), lambda: stack.read_back(run, kept))
        case = next((item for item in record.observations if isinstance(item, run_minimal.MinimalObservation) and item.case == stack.KEPT_CASE), None)
        return (None if case is None else case.values["flags"]), record.cleanup

    def test_both_volumes_and_the_branch_kept_as_planned_read_back_clean(self) -> None:
        flags, cleanup = self.finalize(warehouse_there=True)
        self.assertEqual({"the branch kept": True, "the catalog volume kept": True, "the warehouse volume kept": True}, flags)
        self.assertEqual(run_minimal.CLEAN, cleanup)

    def test_a_warehouse_that_the_engine_lists_as_absent_is_not_recorded_as_kept(self) -> None:
        flags, cleanup = self.finalize(warehouse_there=False)
        self.assertEqual({"the branch kept": True, "the catalog volume kept": True, "the warehouse volume kept": False}, flags)
        self.assertNotEqual(run_minimal.CLEAN, cleanup)


if __name__ == "__main__":
    unittest.main()
