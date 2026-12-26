"""The words that the sources of the runners give the Docker step gate, read without running them (``tests.fast.docker_gate``, invariant 5): for each call of
the gate, every sequence of words that the source can give it. ``test_docker_gate_closed`` holds them against the gate's closed tables.

A word is a literal of the source, or an ``Open`` one: a value that the source does not write at that place. The reading ignores which caller gives which
argument (each parameter has the words of all its callers), so it can hold a sequence that no run sends, and never lacks one that a run does send, apart from
a value that it gives as an ``Open`` of many words.
"""

from __future__ import annotations

import ast
import itertools
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
E2E = ROOT / "tests" / "e2e"
FAST = ROOT / "tests" / "fast"
# The shared modules that build words for the runners, read with them.
SHARED = ("tool_reply", "host_mode", "compose_model", "admitted_launch", "local_secrets", "slot_teardown", "nessie_host")
# The module that gives a typed job the options of the Spark slot.
SLOT = ROOT / "scripts" / "stack" / "spark_slot.py"
# The most sequences that one expression may have. More is an error of the reading, never a shorter list.
MOST = 20000


@dataclass(frozen=True)
class Open:
    """One word that the source does not write (``many`` false), or any number of them."""

    text: str
    many: bool = False


Word = str | Open
Words = tuple[Word, ...]
Function = ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


@dataclass(frozen=True)
class Site:
    """One call of the gate: its place, the method, and each sequence of words that it can give."""

    place: str
    method: str
    words: frozenset[Words]


class Reading:
    """The sources of ``names``, each a runner of ``tests/e2e/``, with the shared modules."""

    def __init__(self, names: Iterable[str]) -> None:
        paths = [E2E / f"{name}.py" for name in names] + [FAST / f"{name}.py" for name in SHARED] + [SLOT]
        self.trees = {path.stem: ast.parse(path.read_text()) for path in paths if path.is_file()}
        self.parents: dict[ast.AST, ast.AST] = {}
        self.module: dict[ast.AST, str] = {}
        self.functions: dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]] = {}
        self.calls: dict[str, list[ast.Call]] = {}
        self.attributes: dict[str, list[ast.expr]] = {}
        self.classes = [node for tree in self.trees.values() for node in ast.walk(tree) if isinstance(node, ast.ClassDef)]
        self.imports = {stem: imported(tree) for stem, tree in self.trees.items()}
        self.held: dict[tuple[int, str], frozenset[Words]] = {}
        self.open: set[tuple[int, str]] = set()
        # How often the reading came back to an expression that it is in: a function that hands its own words on adds none.
        self.cycles = 0
        # The value of each name of a loop over a literal table, while one row of it is read (``rows``).
        self.fixed: dict[str, ast.expr] = {}
        for stem, tree in self.trees.items():
            for node in ast.walk(tree):
                self.module[node] = stem
                self.parents.update((child, node) for child in ast.iter_child_nodes(node))
                if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                    self.functions.setdefault(node.name, []).append(node)
                if isinstance(node, ast.Call):
                    self.calls.setdefault(called(node), []).append(node)
                if isinstance(node, ast.Assign | ast.AnnAssign) and node.value is not None:
                    for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
                        if isinstance(target, ast.Attribute):
                            self.attributes.setdefault(target.attr, []).append(node.value)

    def above(self, node: ast.AST) -> Iterator[ast.AST]:
        while node in self.parents:
            node = self.parents[node]
            yield node

    def sites(self) -> list[Site]:
        """Every call of the gate's ``docker`` and ``command``, of its reader or adapter where it is made, and of ``docker_gate.other``, and each command that
        ``compose_model`` builds for a typed launch."""
        found = []
        for node in (call for calls in self.calls.values() for call in calls):
            function = node.func
            place = f"{self.module[node]}:{node.lineno}"
            if self.module[node] == "compose_model" and called(node) == "built":
                found.append(Site(place, "docker", self.sequence(node.args[1:])))
            if self.module[node] in {*SHARED, SLOT.stem}:
                continue
            if isinstance(function, ast.Attribute) and ast.unparse(function) == "docker_gate.other":
                found.append(Site(place, "other", self.rows(node, node.args[1:])))
            elif isinstance(function, ast.Attribute) and function.attr in ("docker", "command") and is_gate(function.value):
                found.append(Site(place, function.attr, self.sequence(node.args) if function.attr == "docker" else self.words(node.args[0])))
            elif isinstance(function, ast.Call) and isinstance(function.func, ast.Attribute) and function.func.attr in ("reader", "apart"):
                found.append(Site(place, "docker", self.words(node.args[0])))
            elif (handed := next((number for number, one in enumerate(node.args) if ast.unparse(one) == "docker_gate.other"), None)) is not None:
                found.append(Site(place, "other", self.rows(node, node.args[handed + 2 :])))
            elif (handed := next((number for number, one in enumerate(node.args) if is_command(one)), None)) is not None:
                # The gate's method handed to a helper that calls it with the words that follow (``admitted_start(self.gate.command, args, ...)``).
                found.append(Site(place, "command", self.words(node.args[handed + 1])))
        return found

    def rows(self, node: ast.Call, nodes: Sequence[ast.expr]) -> frozenset[Words]:
        """The words of ``nodes``; of a call inside a loop over a literal table of rows, those of each row."""
        loop = next((one for one in self.above(node) if isinstance(one, ast.For)), None)
        if loop is None or not isinstance(loop.target, ast.Tuple) or not isinstance(loop.iter, ast.Tuple | ast.List):
            return self.sequence(nodes)
        found: frozenset[Words] = frozenset()
        kept, self.held = self.held, {}
        for row in loop.iter.elts:
            if not isinstance(row, ast.Tuple):
                raise ValueError("a loop over a table of programs has a row that is no tuple")
            self.fixed = {one.id: value for one, value in zip(loop.target.elts, row.elts, strict=True) if isinstance(one, ast.Name)}
            self.held = {}
            found |= self.sequence(nodes)
        self.held, self.fixed = kept, {}
        return found

    def sequence(self, nodes: Sequence[ast.expr]) -> frozenset[Words]:
        return joined([self.words(node) for node in nodes])

    def words(self, node: ast.expr) -> frozenset[Words]:
        """Every sequence of words that ``node`` can be: of a text one word, of a list or a tuple its words."""
        key = (id(node), "")
        if key in self.held:
            return self.held[key]
        if key in self.open:
            self.cycles += 1
            return frozenset()
        self.open.add(key)
        before = self.cycles
        found = frozenset(self.read(node))
        if not found and self.cycles == before:
            found = frozenset({(Open(ast.unparse(node)[:60]),)})
        self.open.discard(key)
        if self.cycles == before:
            self.held[key] = found
        return found

    def read(self, node: ast.expr) -> Iterable[Words]:
        one: Words = (Open(ast.unparse(node)[:60]),)
        match node:
            case ast.Constant(value=str() as text):
                return [(text,)]
            case ast.Constant(value=None):
                return [()]
            case ast.List() | ast.Tuple():
                return self.sequence(node.elts)
            case ast.Starred(value=ast.GeneratorExp() | ast.ListComp() as value) if of_names(value):
                return [(Open(ast.unparse(value)[:60]),)]
            case ast.Starred(value=ast.Name() | ast.Attribute() | ast.Call() | ast.Subscript() | ast.GeneratorExp() | ast.ListComp() as value):
                return [many(words) for words in self.words(value)]
            case ast.Starred(value=value):
                return self.words(value)
            case ast.IfExp():
                return self.words(node.body) | self.words(node.orelse)
            case ast.BoolOp():
                return frozenset().union(*(self.words(value) for value in node.values))
            case ast.BinOp(op=ast.Add()):
                left, right = self.words(node.left), self.words(node.right)
                return [one] if is_text(node.left) or is_text(node.right) else joined([left, right])
            case ast.Subscript(slice=ast.Slice(lower=ast.Constant(value=int() as first), upper=None)):
                return [after(words, first) for words in self.words(node.value)]
            case ast.ListComp() | ast.GeneratorExp():
                return self.comprehension(node)
            case ast.Call():
                return self.call(node)
            case ast.Name():
                return self.name(node)
            case ast.Attribute(attr=name):
                # An attribute of ``self`` is of its class or of one above or below it; any other is of any class that the module can name.
                near = {self.module[node], *self.imports[self.module[node]]}
                held = [value for value in self.attributes.get(name, []) if self.module[value] in near]
                properties = [one for one in self.functions.get(name, []) if self.module[one] in near and is_property(one)]
                if isinstance(node.value, ast.Name) and node.value.id == "self":
                    family = self.family(node)
                    held = [value for value in held if self.class_of(value) in family]
                    properties = [one for one in properties if self.class_of(one) in family]
                return frozenset().union(*(self.words(value) for value in held), *(self.returned(one) for one in properties)) or [one]
        return [one]

    def class_of(self, node: ast.AST) -> str:
        return next((one.name for one in self.above(node) if isinstance(one, ast.ClassDef)), "")

    def family(self, node: ast.AST) -> set[str]:
        """The class that holds ``node``, with each class above and below it, by name."""
        found = {self.class_of(node)}
        for higher in (True, False):
            step = set(found)
            while step:
                step = {
                    name
                    for one in self.classes
                    for base in (ast.unparse(base).split(".")[-1] for base in one.bases)
                    for name, other in ((base, one.name) if higher else (one.name, base),)
                    if other in step and name not in found
                }
                found |= step
        return found

    def comprehension(self, node: ast.ListComp | ast.GeneratorExp) -> Iterable[Words]:
        """A comprehension over a literal of words for each of some values: that literal's words once, or more often with other values."""
        last = node.generators[-1]
        if (
            isinstance(node.elt, ast.Name)
            and isinstance(last.target, ast.Name)
            and node.elt.id == last.target.id
            and isinstance(last.iter, ast.Tuple | ast.List)
        ):
            return {(), *self.sequence(last.iter.elts)}
        return [(Open(ast.unparse(node)[:60], many=True),)]

    def call(self, node: ast.Call) -> Iterable[Words]:
        name = called(node)
        if name in ("list", "tuple", "sorted") and len(node.args) == 1:
            return self.words(node.args[0])
        if name == "str":
            return [(Open(ast.unparse(node)[:60]),)]
        return frozenset().union(*(self.returned(function) for function in self.named(name, node)))

    def named(self, name: str, node: ast.AST) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
        """The functions of this name that a call at ``node`` can reach: of its module, else of the modules that it imports."""
        found = self.functions.get(name, [])
        here = self.module[node]
        return [one for one in found if self.module[one] == here] or [one for one in found if self.module[one] in self.imports[here]]

    def returned(self, function: ast.FunctionDef | ast.AsyncFunctionDef) -> frozenset[Words]:
        return frozenset().union(*(self.words(one.value) for one in own(function) if isinstance(one, ast.Return) and one.value is not None))

    def name(self, node: ast.Name) -> Iterable[Words]:
        if node.id in self.fixed:
            return self.words(self.fixed[node.id])
        for scope in self.above(node):
            if isinstance(scope, FUNCTIONS) and node.id in parameters(scope):
                return self.parameter(scope, node.id)
            if isinstance(scope, ast.FunctionDef | ast.AsyncFunctionDef | ast.Module):
                found = self.assigned(scope, node.id)
                if found:
                    return found
            if isinstance(scope, ast.ListComp | ast.GeneratorExp) and any(node.id in names_of(one.target) for one in scope.generators):
                return [(Open(node.id),)]
        here = self.imports[self.module[node]]
        elsewhere = frozenset().union(*(self.assigned(tree, node.id) for stem, tree in self.trees.items() if stem in here and node.id in here))
        return elsewhere or [(Open(node.id),)]

    def assigned(self, scope: ast.AST, name: str) -> frozenset[Words]:
        """The words of the variable ``name`` of ``scope``: each value that it is given, with each later addition in its order or without it."""
        first: set[Words] = set()
        later: list[frozenset[Words]] = []
        for node in own(scope):
            if isinstance(node, ast.Assign | ast.AnnAssign) and node.value is not None:
                for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
                    first |= self.bound(target, node.value, name)
            if isinstance(node, ast.For) and name in names_of(node.target):
                values = node.iter.elts if isinstance(node.iter, ast.Tuple | ast.List) else []
                first |= frozenset().union(*(self.bound(node.target, value, name) for value in values)) or {(Open(name),)}
            if isinstance(node, ast.With):
                for item in node.items:
                    if item.optional_vars is not None and name in names_of(item.optional_vars):
                        first.add((Open(name),))
            if isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name) and node.target.id == name:
                later.append(self.words(node.value) | {()})
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and ast.unparse(node.func.value) == name and node.args:
                if node.func.attr in ("append", "extend"):
                    later.append(self.words(node.args[0]) | {()})
                if node.func.attr in ("insert", "remove", "pop"):
                    later.append(frozenset({(Open(f"{name}.{node.func.attr}", many=True),)}))
        return joined([frozenset(first), *later]) if first else frozenset()

    def bound(self, target: ast.expr, value: ast.expr, name: str) -> frozenset[Words]:
        """The words of ``name`` when ``value`` is assigned to ``target``, a name or a tuple of names."""
        if isinstance(target, ast.Name):
            return self.words(value) if target.id == name else frozenset()
        if not isinstance(target, ast.Tuple) or name not in names_of(target):
            return frozenset()
        index = next(number for number, one in enumerate(target.elts) if name in names_of(one))
        if isinstance(value, ast.Tuple):
            return self.bound(target.elts[index], value.elts[index], name)
        results = [value]
        if isinstance(value, ast.Call):
            results = [
                one.value for function in self.named(called(value), value) for one in own(function) if isinstance(one, ast.Return) and one.value is not None
            ]
        parts = [one.elts[index] for one in results if isinstance(one, ast.Tuple) and len(one.elts) == len(target.elts)]
        return frozenset().union(*(self.words(one) for one in parts)) or frozenset({(Open(name),)})

    def parameter(self, function: Function, name: str) -> frozenset[Words]:
        """The words that the callers of ``function`` give its parameter ``name``, and its default when one gives none."""
        key = (id(function), name)
        if key in self.held:
            return self.held[key]
        if key in self.open:
            self.cycles += 1
            return frozenset()
        self.open.add(key)
        before = self.cycles
        given = function.args
        ordered = [one.arg for one in [*given.posonlyargs, *given.args]]
        defaults = dict(zip(reversed(ordered), reversed(given.defaults), strict=False))
        defaults |= {one.arg: value for one, value in zip(given.kwonlyargs, given.kw_defaults, strict=True) if value is not None}
        found: set[Words] = set()
        for call in self.callers(function):
            skipped = 1 if ordered[:1] in (["self"], ["cls"]) else 0
            found |= self.argument(call, ordered[skipped:], given.vararg.arg if given.vararg else None, name, defaults.get(name))
        self.open.discard(key)
        result = frozenset(found)
        if not found and self.cycles == before:
            # No call of the sources gives it: the function is handed on, for example as the reader of the shared launch path.
            result = frozenset(
                {(Open(f"{self.module[function]}.{getattr(function, 'name', 'lambda')}.{name}", many=given.vararg is not None and given.vararg.arg == name),)}
            )
        if self.cycles == before:
            self.held[key] = result
        return result

    def argument(self, call: ast.Call, ordered: list[str], rest: str | None, name: str, default: ast.expr | None) -> frozenset[Words]:
        starred = next((number for number, one in enumerate(call.args) if isinstance(one, ast.Starred)), len(call.args))
        if name == rest:
            if starred < len(ordered):
                return frozenset({(Open(ast.unparse(call)[:60], many=True),)})
            return self.sequence(call.args[len(ordered) :])
        for keyword in call.keywords:
            if keyword.arg == name:
                return self.words(keyword.value)
        if name not in ordered:
            # A parameter that is given by its name alone: a starred argument never fills it.
            return self.words(default) if default is not None else frozenset()
        index = ordered.index(name)
        if index < starred:
            return self.words(call.args[index])
        if starred < len(call.args) and index >= starred:
            return frozenset({(Open(ast.unparse(call)[:60]),)})
        return self.words(default) if default is not None else frozenset()

    def callers(self, function: Function) -> list[ast.Call]:
        if isinstance(function, ast.Lambda):
            held = self.parents.get(function)
            names = [one.id for one in held.targets if isinstance(one, ast.Name)] if isinstance(held, ast.Assign) else []
            return [call for name in names for call in self.calls.get(name, []) if self.module[call] == self.module[function]]
        home = self.module[function]
        if function.name == "__init__":
            return self.constructions(self.parents[function])
        near = [call for call in self.calls.get(function.name, []) if self.sees(call, home)]
        # The gate's own methods are not a runner's of the same name.
        return [call for call in near if not (isinstance(call.func, ast.Attribute) and is_gate(call.func.value))]

    def sees(self, node: ast.AST, home: str) -> bool:
        """Whether a name of the module ``home`` can stand at ``node``: in that module, or in one that imports it."""
        return self.module[node] == home or home in self.imports[self.module[node]]

    def constructions(self, made: ast.AST) -> list[ast.Call]:
        """The calls that reach the constructor of the class ``made``: of the class, of each class below it that has none of its own, and by ``super()``."""
        if not isinstance(made, ast.ClassDef):
            return []
        home = self.module[made]
        found = [call for call in self.calls.get(made.name, []) if self.sees(call, home)]
        for below in self.classes:
            if not self.sees(below, home) or made.name not in {ast.unparse(base).split(".")[-1] for base in below.bases}:
                continue
            own_one = next((part for part in below.body if isinstance(part, ast.FunctionDef) and part.name == "__init__"), None)
            if own_one is None:
                found += self.constructions(below)
            else:
                found += [call for call in ast.walk(own_one) if isinstance(call, ast.Call) and ast.unparse(call.func) == "super().__init__"]
        return found


def called(node: ast.Call) -> str:
    return node.func.id if isinstance(node.func, ast.Name) else node.func.attr if isinstance(node.func, ast.Attribute) else ""


def is_gate(node: ast.expr) -> bool:
    text = ast.unparse(node)
    return text.split(".")[-1] == "gate" or text.startswith("docker_gate.gate(") or text.endswith(".gate()")


def is_command(node: ast.expr) -> bool:
    """Whether ``node`` is the gate's own method ``command``, as a value."""
    return isinstance(node, ast.Attribute) and node.attr == "command" and is_gate(node.value)


def is_property(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(isinstance(mark, ast.Name) and mark.id == "property" for mark in function.decorator_list)


def is_text(node: ast.expr) -> bool:
    return isinstance(node, ast.JoinedStr) or (isinstance(node, ast.Constant) and isinstance(node.value, str))


def of_names(node: ast.GeneratorExp | ast.ListComp) -> bool:
    """Whether each value of ``node`` is a plain name, so none is an option: ``compose_model.checked`` refuses every other."""
    return isinstance(node.elt, ast.Call) and called(node.elt) == "checked" and ast.unparse(node.elt.args[0]) == "NAME"


def many(words: Words) -> Words:
    """``words`` of a starred value: one that the source does not write is any number of words."""
    return tuple(Open(word.text, many=True) for word in words if isinstance(word, Open)) if len(words) == 1 and isinstance(words[0], Open) else words


def after(words: Words, count: int) -> Words:
    """``words`` after the first ``count``. A place of many words among those stays: how many of it are left is not written."""
    kept = tuple(word for word in words[:count] if isinstance(word, Open) and word.many)
    return kept + words[count:]


def joined(parts: Sequence[frozenset[Words]]) -> frozenset[Words]:
    """Each sequence that takes one of each of ``parts`` in their order."""
    found: frozenset[Words] = frozenset({()})
    for part in parts:
        found = frozenset(tuple(itertools.chain(first, then)) for first in found for then in part)
        if len(found) > MOST:
            raise ValueError("a call of the gate has too many forms to read")
    return found


def own(scope: ast.AST) -> Iterator[ast.AST]:
    """The nodes of ``scope`` in the order of the source, without those of a function or class inside it."""
    for child in ast.iter_child_nodes(scope):
        yield child
        if not isinstance(child, (*FUNCTIONS, ast.ClassDef)):
            yield from own(child)


def names_of(target: ast.AST) -> set[str]:
    return {node.id for node in ast.walk(target) if isinstance(node, ast.Name)}


def parameters(function: Function) -> set[str]:
    given = function.args
    return {one.arg for one in [*given.posonlyargs, *given.args, *given.kwonlyargs, *([given.vararg] if given.vararg else [])]}


def imported(tree: ast.Module) -> set[str]:
    """The last name of each module that ``tree`` imports, or takes a name from."""
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            found |= {node.module.split(".")[-1], *(one.name for one in node.names)}
        if isinstance(node, ast.Import):
            found |= {one.name.split(".")[-1] for one in node.names}
    return found
