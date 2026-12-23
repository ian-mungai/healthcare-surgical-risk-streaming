"""The clock of the ingestion's service calls is read only through ``scripts.deadline.Deadline``, made once at the top of each operation.

The scan reads the syntax tree of the raw copy, its Airbyte client, the Nessie client and the ingestion runner's Dagster and Nessie layers (the runner is
Git-ignored: its part is skipped when it is not on this computer), and of every helper that they call: a function of the same file, a method of the same
class called on ``self``, every method of that name of a class of the same file for a method called on any other object (a parameter or a value whose
class the scan cannot know), and a function or class that they import from a module of the project, followed into that module. It fails on:

- a call of a clock of ``time`` (``monotonic``, ``time``, ``perf_counter`` and their ``_ns`` forms) under any name: ``time.monotonic()``, a module alias
  (``import time as clock``), a name alias (``from time import monotonic as tick``) or a name that an assignment binds to one (``now = time.monotonic``),
  which would be a clock read that no deadline governs;
- a ``Deadline(...)`` or ``Deadline.at(...)`` made anywhere but the top of an operation, under any name (an import alias, a module alias of
  ``scripts.deadline`` or an assignment), whatever its seconds (a fixed number, a constant or a value passed down): a part of an operation is
  ``Deadline.within`` of the operation's own deadline, which keeps its absolute end, and never a new deadline made from the time that is left;
- two ``Deadline(...)`` in one function, top or not: an operation has one deadline;
- a helper of a project module that cannot be read, so the scan cannot see what it does.

``scripts/deadline.py`` itself, the one owner of the clock, is not followed. ``NOT_BUDGETS`` names, by file and function, the few clock reads that a
followed helper makes for no budget of a service call: the fixed grace wait of the process layer after it killed a program whose own timeout (the call's
part of the deadline) had passed, and the time stamp of a kept error file's name. Each other function of those files is scanned.

The raw copy keeps ``time.time`` as the default of its ``now`` parameter, a reference and no call: it stamps the attempt with the wall time that Airbyte's
job times are compared with, and no budget rests on it.
"""

from __future__ import annotations

import ast
import unittest
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CLOCKS = {"monotonic", "time", "perf_counter", "monotonic_ns", "time_ns", "perf_counter_ns"}
PROJECT_PACKAGES = ("scripts", "spark", "orchestration", "tests")
CLOCK_OWNER = "scripts/deadline.py"
DEADLINE_MODULE = "scripts.deadline"
# The constructors of ``Deadline`` beside the class itself: each makes a deadline as the class does.
DEADLINE_MAKERS = frozenset({"at"})
# The clock reads of followed helpers that set no budget of a service call, by file and function: the fixed wait for a killed process group to be gone
# (after the program's own timeout, which the caller's deadline gave, had passed), the time stamp in the name of a kept raw error file and the wait for the
# local Terraform state's file lock (``StateLock.__enter__``, its own ``LOCK_DEADLINE_SECONDS``), which the runner's ``Host`` takes once to read the
# state file on this computer before any call to a service.
NOT_BUDGETS = frozenset({("scripts/process.py", "stop_group"), ("scripts/aws_cli.py", "keep_raw_error"), ("scripts/infra/local_state.py", "__enter__")})
# Each file with the functions that are the top of an operation and may make its one deadline, a method by its class (``Class.method``); None scans the
# whole file. The Airbyte client's ``send`` is the wire deadline of one exchange from the budget that its caller passes, and ``call`` is the client's own
# limit for a call that no operation governs.
SCANNED: dict[str, tuple[frozenset[str] | None, frozenset[str]]] = {
    "scripts/ingestion/raw_copy.py": (None, frozenset({"start", "cancel", "wait", "status_report", "owned_record"})),
    "scripts/ingestion/airbyte_api.py": (None, frozenset({"HttpAirbyteApi.send", "HttpAirbyteApi.call"})),
    "scripts/stack/nessie.py": (None, frozenset({"main", "NessieClient.__init__"})),
}
RUNNER = "tests/e2e/ingestion_host.py"
# The runner's layers: a top-level function or class, or a method as ``Class.method`` (the host's web transport is private to the host since round 26).
RUNNER_LAYERS = frozenset(
    {
        "LaunchAttempt", "launched_by", "named_runs", "whole", "run_row", "CommandGate", "Host._graphql_exchange", "Host._launch_reply",
        "Host._terminate_reply", "Host._run_reply", "Host.checked_folder", "ExecNessie", "Context.launch", "Context.finish", "end_dagster_runs",
    }
)  # fmt: skip
RUNNER_TOPS = frozenset({"Context.launch", "Context.finish", "Host.checked_folder", "CommandGate.cleanup_deadline"})

Definition = ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef


@dataclass
class Module:
    """One parsed file: its top-level definitions, the methods of each class, and what its imports bind."""

    path: str
    tree: ast.Module
    tops: frozenset[str]
    clock_modules: set[str] = field(default_factory=set)
    clock_names: set[str] = field(default_factory=set)
    deadline_names: set[str] = field(default_factory=lambda: {"Deadline"})
    deadline_modules: set[str] = field(default_factory=set)
    imported: dict[str, tuple[str, str]] = field(default_factory=dict)
    modules: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for node in ast.walk(self.tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "time":
                        self.clock_modules.add(alias.asname or "time")
                    elif alias.name == DEADLINE_MODULE:
                        self.deadline_modules.add(alias.asname or alias.name)
                    elif alias.asname and alias.name.split(".")[0] in PROJECT_PACKAGES:
                        self.modules[alias.asname] = alias.name
            elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                for alias in node.names:
                    bound = alias.asname or alias.name
                    if node.module == "time" and alias.name in CLOCKS:
                        self.clock_names.add(bound)
                    elif node.module == DEADLINE_MODULE and alias.name == "Deadline":
                        self.deadline_names.add(bound)
                    elif node.module == "scripts" and alias.name == "deadline":
                        self.deadline_modules.add(bound)
                    elif node.module.split(".")[0] in PROJECT_PACKAGES:
                        if (ROOT / f"{node.module.replace('.', '/')}/{alias.name}.py").is_file():
                            self.modules[bound] = f"{node.module}.{alias.name}"
                        else:
                            self.imported[bound] = (node.module, alias.name)
        self.resolve_assignments()

    def resolve_assignments(self) -> None:
        """Bind each name that an assignment anywhere in the file makes an alias of a clock, of ``time`` or of ``Deadline`` (``now = time.monotonic``,
        ``tick = monotonic``, ``clock = time``, ``End = Deadline``), until no assignment adds one: a later call of the alias is a call of what it names."""
        pairs = [
            (target.id, node.value)
            for node in ast.walk(self.tree)
            if isinstance(node, ast.Assign | ast.AnnAssign | ast.NamedExpr) and node.value is not None
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
            if isinstance(target, ast.Name)
        ]
        changed = True
        while changed:
            changed = False
            for name, value in pairs:
                for kind in (self.clock_names, self.clock_modules, self.deadline_names):
                    if name not in kind and self.names(value, kind):
                        kind.add(name)
                        changed = True

    def names(self, value: ast.expr, kind: set[str]) -> bool:
        """Whether ``value`` is a reference to what ``kind`` holds: a bound name, or for clocks ``<time module>.<clock>``, for ``Deadline`` the attribute of
        a module alias of ``scripts.deadline``."""
        if isinstance(value, ast.Name):
            return value.id in kind
        if isinstance(value, ast.Attribute) and isinstance(value.value, ast.Name):
            if kind is self.clock_names:
                return value.value.id in self.clock_modules and value.attr in CLOCKS
            if kind is self.deadline_names:
                return value.value.id in self.deadline_modules and value.attr == "Deadline"
        return False

    def is_clock(self, target: ast.expr) -> str | None:
        """The text of a clock that a call target names (``time.monotonic``, an alias of one), or None."""
        if isinstance(target, ast.Attribute) and isinstance(target.value, ast.Name) and target.value.id in self.clock_modules and target.attr in CLOCKS:
            return f"{target.value.id}.{target.attr}"
        if isinstance(target, ast.Name) and target.id in self.clock_names:
            return target.id
        return None

    def is_deadline(self, target: ast.expr) -> bool:
        """Whether a call target makes a ``Deadline``: the class under any name that the file binds to it, or its constructor of an absolute end."""
        if self.names(target, self.deadline_names):
            return True
        return isinstance(target, ast.Attribute) and target.attr in DEADLINE_MAKERS and self.names(target.value, self.deadline_names)

    def methods(self, name: str) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
        """Every method called ``name`` of a class of this file: a call on an object that the scan cannot type may reach any of them."""
        return [
            item
            for node in self.tree.body
            if isinstance(node, ast.ClassDef)
            for item in node.body
            if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef) and item.name == name
        ]

    def definition(self, name: str) -> Definition | None:
        return next((node for node in self.tree.body if isinstance(node, Definition) and node.name == name), None)


def module_path(module: str) -> str:
    return f"{module.replace('.', '/')}.py"


class Scan:
    """The scan of one file and of every helper that it reaches. ``found`` holds each problem as ``line: what`` (``path:line: what`` in another file)."""

    def __init__(self, source: str, path: str, tops: frozenset[str]) -> None:
        self.found: list[str] = []
        self.loaded: dict[str, Module] = {path: Module(path, ast.parse(source), tops)}
        self.first = path
        self.done: set[int] = set()

    def load(self, path: str) -> Module | None:
        if path not in self.loaded:
            file = ROOT / path
            if not file.is_file():
                return None
            self.loaded[path] = Module(path, ast.parse(file.read_text(encoding="utf-8")), SCANNED.get(path, (None, frozenset()))[1])
        return self.loaded[path]

    def report(self, module: Module, line: int, what: str) -> None:
        self.found.append(f"{line}: {what}" if module.path == self.first else f"{module.path}:{line}: {what}")

    def follow(self, module: Module, node: Definition, owner: ast.ClassDef | None = None) -> None:
        """Scan a definition once: a function with its nested functions and lambdas, or a class with each of its methods."""
        if id(node) in self.done:
            return
        self.done.add(id(node))
        if (module.path, node.name) in NOT_BUDGETS:
            return
        if isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, Definition):
                    self.follow(module, item, node)
            return
        made = [inner.lineno for inner in ast.walk(node) if isinstance(inner, ast.Call) and self.call(module, inner, owner)]
        # A top names a method by its class, so the top of one class does not exempt a method of the same name of another.
        for line in made if (node.name if owner is None else f"{owner.name}.{node.name}") not in module.tops else ():
            self.report(module, line, f"a deadline of its own in {node.name}")
        if len(made) > 1:
            self.report(module, sorted(made)[1], f"two deadlines in {node.name}")

    def call(self, module: Module, node: ast.Call, owner: ast.ClassDef | None) -> bool:
        """Check one call and follow the helper that it calls. True for a ``Deadline(...)``."""
        target = node.func
        clock = module.is_clock(target)
        if clock is not None:
            self.report(module, node.lineno, f"{clock}()")
        if module.is_deadline(target):
            return True
        if isinstance(target, ast.Name):
            local = module.definition(target.id)
            if local is not None:
                self.follow(module, local)
            elif target.id in module.imported:
                self.imported(module, node.lineno, *module.imported[target.id])
        elif isinstance(target, ast.Attribute):
            if isinstance(target.value, ast.Name) and target.value.id == "self" and owner is not None:
                method = next((item for item in owner.body if isinstance(item, Definition) and item.name == target.attr), None)
                if method is not None:
                    self.follow(module, method, owner)
            elif isinstance(target.value, ast.Name) and target.value.id in module.modules:
                self.imported(module, node.lineno, module.modules[target.value.id], target.attr)
            elif not (isinstance(target.value, ast.Name) and (target.value.id in module.clock_modules or target.value.id in module.deadline_modules)):
                # A method of an object that the scan cannot type (a parameter, an attribute, a value): every method of that name of a class of the file.
                for method in module.methods(target.attr):
                    self.follow(module, method, self.owner_of(module, method))
        return False

    @staticmethod
    def owner_of(module: Module, method: ast.FunctionDef | ast.AsyncFunctionDef) -> ast.ClassDef | None:
        return next((node for node in module.tree.body if isinstance(node, ast.ClassDef) and method in node.body), None)

    def imported(self, module: Module, line: int, source: str, name: str) -> None:
        """Follow ``name`` of the project module ``source`` into that module: a function or a class, or the name that the module itself imports there. A
        module that is not there, or that neither defines, imports nor assigns the name, cannot be followed and is reported."""
        path = module_path(source)
        if path == CLOCK_OWNER:
            return
        other = self.load(path)
        found = other.definition(name) if other is not None else None
        if other is not None and found is not None:
            self.follow(other, found)
        elif other is not None and name in other.imported:
            self.imported(other, line, *other.imported[name])
        elif other is None or not (name in other.modules or assigned(other, name)):
            self.report(module, line, f"{name} of {source} cannot be followed")


def assigned(module: Module, name: str) -> bool:
    """Whether the module binds ``name`` at its top level by an assignment (a constant or an alias), which has no body of its own to follow."""
    targets = [target for node in module.tree.body if isinstance(node, ast.Assign) for target in node.targets]
    targets += [node.target for node in module.tree.body if isinstance(node, ast.AnnAssign)]
    return any(isinstance(target, ast.Name) and target.id == name for target in targets)


def order(item: str) -> tuple[str, int, str]:
    """Problems of the scanned file first, by line, then those of each followed file, by path and line."""
    where, _, what = item.rpartition(": ")
    path, _, line = where.rpartition(":")
    return path, int(line), what


def problems(source: str, layers: frozenset[str] | None, tops: frozenset[str], path: str = "<scanned>") -> list[str]:
    """Each clock read, each deadline made outside an operation's top, each function with two deadlines and each helper that cannot be followed, as
    ``line: what``, in the scanned parts of ``source`` (all of it for ``layers`` None; else each top-level function or class, or ``Class.method``, that
    ``layers`` names) and in every helper that they reach."""
    scan = Scan(source, path, tops)
    module = scan.loaded[path]
    for node in module.tree.body:
        if isinstance(node, Definition):
            if layers is None or node.name in layers:
                scan.follow(module, node)
            elif isinstance(node, ast.ClassDef):
                # A layer may name one method of a class as ``Class.method``.
                for item in node.body:
                    if isinstance(item, Definition) and f"{node.name}.{item.name}" in layers:
                        scan.follow(module, item, node)
        elif layers is None:
            for inner in ast.walk(node):
                if isinstance(inner, ast.Call) and scan.call(module, inner, None):
                    scan.report(module, inner.lineno, "a deadline of its own in <module>")
    return sorted(set(scan.found), key=order)


def defined(source: str) -> set[str]:
    """Every name that a layer can give in ``source``: each top-level function and class, and each method as ``Class.method``."""
    names: set[str] = set()
    for node in ast.parse(source).body:
        if isinstance(node, Definition):
            names.add(node.name)
        if isinstance(node, ast.ClassDef):
            names |= {f"{node.name}.{item.name}" for item in node.body if isinstance(item, Definition)}
    return names


def planted_in(source: str, name: str, statement: str = "time.monotonic()") -> tuple[str, int]:
    """``source`` with ``statement`` (a clock read by default) as the first statement of the method ``Class.method``, and the line that it is on. A method
    that the source does not hold raises ``LookupError``."""
    owner, _, method = name.partition(".")
    for node in ast.parse(source).body:
        if isinstance(node, ast.ClassDef) and node.name == owner:
            for item in node.body:
                if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef) and item.name == method:
                    first = item.body[0]
                    lines = source.splitlines(keepends=True)
                    lines.insert(first.lineno - 1, " " * first.col_offset + statement + "\n")
                    return "".join(lines), first.lineno
    raise LookupError(name)


class OneDeadlineScanTest(unittest.TestCase):
    def test_no_scanned_file_reads_the_clock_or_starts_a_budget_outside_its_deadline(self) -> None:
        for path, (layers, tops) in SCANNED.items():
            with self.subTest(path=path):
                self.assertEqual([], problems((ROOT / path).read_text(encoding="utf-8"), layers, tops, path))

    @unittest.skipUnless((ROOT / RUNNER).is_file(), "the runner is untracked and not on this computer")
    def test_the_runners_dagster_and_nessie_layers_read_the_clock_only_through_their_deadline(self) -> None:
        self.assertEqual([], problems((ROOT / RUNNER).read_text(encoding="utf-8"), RUNNER_LAYERS, RUNNER_TOPS, RUNNER))

    @unittest.skipUnless((ROOT / RUNNER).is_file(), "the runner is untracked and not on this computer")
    def test_every_layer_of_the_runner_names_a_definition_that_the_runner_holds(self) -> None:
        # Round 27 (review of aec183d6, Low 2): a layer name that the runner no longer defines scans nothing.
        self.assertEqual([], sorted(RUNNER_LAYERS - defined((ROOT / RUNNER).read_text(encoding="utf-8"))))

    @unittest.skipUnless((ROOT / RUNNER).is_file(), "the runner is untracked and not on this computer")
    def test_the_scan_reaches_each_method_that_the_runners_layers_name(self) -> None:
        source = (ROOT / RUNNER).read_text(encoding="utf-8")
        for name in sorted(item for item in RUNNER_LAYERS if "." in item):
            with self.subTest(layer=name):
                planted, line = planted_in(source, name)
                self.assertIn(f"{line}: time.monotonic()", problems(planted, RUNNER_LAYERS, RUNNER_TOPS, RUNNER))
                self.assertIn(f"{line}: time.monotonic()", problems(planted, frozenset({name}), RUNNER_TOPS, RUNNER))

    @unittest.skipUnless((ROOT / RUNNER).is_file(), "the runner is untracked and not on this computer")
    def test_a_deadline_planted_in_the_gates_launch_is_flagged(self) -> None:
        # Round 28 (review of b258f701, Low 2): an exemption names its class, so Context.launch's exemption does not cover CommandGate.launch.
        planted, line = planted_in((ROOT / RUNNER).read_text(encoding="utf-8"), "CommandGate.launch", "Deadline(1)")
        self.assertIn(f"{line}: a deadline of its own in launch", problems(planted, RUNNER_LAYERS, RUNNER_TOPS, RUNNER))

    def test_every_exemption_names_a_definition_and_a_method_by_its_class(self) -> None:
        # Round 28 (review of b258f701, Low 2): a top is a top-level function or ``Class.method``; a bare name of a method exempts nothing.
        for path, tops in {RUNNER: RUNNER_TOPS, **{path: tops for path, (_, tops) in SCANNED.items()}}.items():
            if (ROOT / path).is_file():
                with self.subTest(path=path):
                    self.assertEqual([], sorted(tops - defined((ROOT / path).read_text(encoding="utf-8"))))

    def test_the_scan_finds_a_clock_read_and_a_budget_of_its_own_and_passes_one_deadline_at_a_top(self) -> None:
        bad = (
            "import time\nfrom time import monotonic\n"
            "def helper(x):\n    ends = time.monotonic() + 5\n    return monotonic(), Deadline(30), Deadline(LIMIT * 2)\n"
        )
        self.assertEqual(
            ["4: time.monotonic()", "5: a deadline of its own in helper", "5: monotonic()", "5: two deadlines in helper"],
            problems(bad, None, frozenset()),
        )
        good = "def start(budget):\n    deadline = Deadline(START_SECONDS)\n    return deadline.within(budget), deadline.budget(5)\n"
        self.assertEqual([], problems(good, None, frozenset({"start"})))

    def test_the_scan_resolves_aliases_follows_helpers_and_finds_every_deadline_outside_a_top(self) -> None:
        # The reviewer's probes of round 9 (I19), each of which the earlier scan passed.
        cases = {
            "aliased name": ("from time import monotonic as tick\n\ndef helper():\n    return tick()\n", None, frozenset({"start"}), ["4: tick()"]),
            "aliased module": ("import time as clock\n\ndef helper():\n    return clock.monotonic()\n", None, frozenset({"start"}), ["4: clock.monotonic()"]),
            "fresh deadline from an argument": (
                "def helper(seconds):\n    return Deadline(seconds)\n",
                None,
                frozenset({"start"}),
                ["2: a deadline of its own in helper"],
            ),
            "second deadline at a top": ("def start():\n    return Deadline(30), Deadline(30)\n", None, frozenset({"start"}), ["2: two deadlines in start"]),
            "called helper outside the runner's layer list": (
                "import time\n\ndef helper():\n    return time.monotonic()\n\ndef launch():\n    return helper()\n",
                frozenset({"launch"}),
                RUNNER_TOPS,
                ["4: time.monotonic()"],
            ),
            "external helper that cannot be read": (
                "from scripts.tools import fresh_budget\n\ndef launch():\n    return fresh_budget()\n",
                frozenset({"launch"}),
                RUNNER_TOPS,
                ["4: fresh_budget of scripts.tools cannot be followed"],
            ),
            # The reviewer's probes of round 10 (Medium 14), each of which the scan of round 10 passed.
            "aliased deadline import": (
                "from scripts.deadline import Deadline as NewEnd\n\ndef helper():\n    return NewEnd(30)\n",
                None,
                frozenset({"start"}),
                ["4: a deadline of its own in helper"],
            ),
            "deadline of a module alias": (
                "import scripts.deadline as ends\n\ndef helper():\n    return ends.Deadline(30), ends.Deadline.at(5.0)\n",
                None,
                frozenset({"start"}),
                ["4: a deadline of its own in helper", "4: two deadlines in helper"],
            ),
            "deadline assigned before the call": (
                "End = Deadline\n\ndef helper():\n    made = End\n    return made(30)\n",
                None,
                frozenset({"start"}),
                ["5: a deadline of its own in helper"],
            ),
            "clock assigned before the call": (
                "from time import monotonic\n\ndef launch():\n    now = monotonic\n    return now()\n",
                None,
                frozenset({"launch"}),
                ["5: now()"],
            ),
            "module clock assigned before the call": (
                "import time\n\ndef launch():\n    tick = time.monotonic\n    return tick()\n",
                None,
                frozenset({"launch"}),
                ["5: tick()"],
            ),
            "clock in a method of another object": (
                "import time\n\nclass Host:\n    def run(self):\n        return time.monotonic()\n\ndef launch(host):\n    return host.run()\n",
                frozenset({"launch"}),
                RUNNER_TOPS,
                ["5: time.monotonic()"],
            ),
            # Round 28 (review of b258f701, Low 2): the exemption of one class's method does not cover a method of the same name of another class.
            "a top that names its class": (
                "class A:\n    def go(self):\n        return Deadline(5)\n\nclass B:\n    def go(self):\n        return Deadline(5)\n",
                None,
                frozenset({"A.go"}),
                ["7: a deadline of its own in go"],
            ),
            "a method called on self": (
                "class Gate:\n    def act(self):\n        return self.helper()\n\n    def helper(self):\n        return Deadline(5)\n",
                None,
                frozenset(),
                ["6: a deadline of its own in helper"],
            ),
        }
        for name, (source, layers, tops, expected) in cases.items():
            with self.subTest(name):
                self.assertEqual(expected, problems(source, layers, tops))

    def test_the_scan_follows_a_helper_into_an_imported_project_module(self) -> None:
        # ``fixed_sample_selection`` is a real helper of the project: it is followed and is clean, and a call of a function that it lacks is reported.
        clean = "from scripts.ingestion.connection import fixed_sample_selection\n\ndef start():\n    return fixed_sample_selection()\n"
        self.assertEqual([], problems(clean, None, frozenset({"start"})))
        missing = "from scripts.ingestion.connection import no_such_helper\n\ndef start():\n    return no_such_helper()\n"
        self.assertEqual(["4: no_such_helper of scripts.ingestion.connection cannot be followed"], problems(missing, None, frozenset({"start"})))


if __name__ == "__main__":
    unittest.main()
