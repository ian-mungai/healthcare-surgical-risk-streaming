"""The walk of ``tests/fast/import_probe.py``: after that program has imported a module of a snapshot in a fresh interpreter, write, as JSON, every file
of the snapshot that Python loads for it.

For each file of the snapshot that is loaded, every import statement of it that the import did not run (inside a function, or in a branch that did not
run) is run again by Python in that module's names, and every call whose function is Python's ``import_module`` or ``__import__`` is run, so Python
resolves each module, each name of a ``from`` import and each fromlist. A call is judged by the binding of its function at the call: the module's
statements are read in order, and the imports of the function (or functions) around a call come before the module's names, never another
function's. A name of an import function, its module or an alias of an import function is bound once: a second binding or a deletion
of it at any scope, in a branch that runs or not (a ``type`` statement included), and any binding of ``__import__`` are refused by their line,
because which binding a call meets then depends on the run. An alias of a module that holds an import function (``importlib`` or ``builtins`` under
another name), or of an import function, is bound once too, whether a module statement or a function binds it; a subscript or attribute target binds
no name. The walk reads a module's attributes as the module holds them, so no ``__getattr__`` of the snapshot runs. The forms that the walk cannot
replay are refused by their place with a fixed reason: an import function used as a value other than an alias of a module statement (passed to
``functools.partial`` or ``map``, stored in a container, returned), a module that holds one (``importlib``, ``builtins``) used as a value other than
by its attributes (passed to ``getattr``, as a module's ``__getattr__`` that hands out its functions does), an import function named as text
(``getattr`` of ``import_module``), and a call inside a function whose function or arguments are the function's own values.

Python's messages can quote a file, so they never leave this program: the answer names a file of the snapshot (or an installed module) and a line with a
fixed reason, and anything that the imported code prints is dropped.
"""

from __future__ import annotations

import ast
import builtins
import importlib
import inspect
import json
import runpy
import sys
import tempfile
import types
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, TextIO, cast

IMPORTERS = (importlib.import_module, builtins.__import__, importlib.__import__)
IMPORTER_NAMES = {"import_module", "__import__"}
IMPORTER_MODULES = {"importlib", "builtins"}
# The names of Python's import functions and their module, whose binding the walk reads once: any other binding or deletion of them, or of an alias of an
# import function, at any scope and whether its branch runs or not, is refused by its line.
IMPORT_NAMES = {"__import__", "import_module", "importlib"}
REBOUND = "a rebinding or deletion of an import function's name, which the probe does not judge"
UNSET = object()


class Refused(Exception):
    """An import that Python does not complete, or a form that the probe cannot run. The message names a place and a fixed reason only."""


def dotted(relative: str) -> str:
    """The module name of the file ``relative`` of the snapshot."""
    return ".".join(Path(relative).with_suffix("").parts).removesuffix(".__init__")


def place_of(tree: Path, filename: str | None, line: int | None) -> str | None:
    """``file:line`` of ``filename``: its path in the snapshot, or the module name of an installed file, by the import path entry that holds it."""
    if not filename:
        return None
    path = Path(filename).resolve()
    if path.is_relative_to(tree):
        name = path.relative_to(tree).as_posix()
    else:
        holders = [Path(entry).resolve() for entry in sys.path[1:] if entry and path.is_relative_to(Path(entry).resolve())]
        if not holders:
            return None
        name = dotted(path.relative_to(max(holders, key=lambda entry: len(entry.parts))).as_posix())
    return f"{name}:{line or 0}"


def innermost(tree: Path, error: BaseException) -> str | None:
    """``file:line`` of the innermost frame of ``error``'s traceback that runs a file of the snapshot: the statement whose import stopped."""
    found = None
    frame = error.__traceback__
    while frame is not None:
        found = place_of(tree, frame.tb_frame.f_code.co_filename, frame.tb_lineno) if Path(frame.tb_frame.f_code.co_filename).is_relative_to(tree) else found
        frame = frame.tb_next
    return found


def refusal(tree: Path, error: BaseException, fallback: str) -> Refused:
    """The fixed refusal of an error that an import raised, by the place that Python names; never the error's text."""
    if isinstance(error, SyntaxError):
        return Refused(f"{place_of(tree, error.filename, error.lineno) or fallback}: Python that does not compile or whose compile warns")
    where = innermost(tree, error) or fallback
    if isinstance(error, ModuleNotFoundError):
        return Refused(f"{where}: an import that names no tracked module or module that Python holds")
    if isinstance(error, ImportError):
        return Refused(f"{where}: an import of a name that its module does not hold")
    if isinstance(error, (NameError, UnboundLocalError)):
        return Refused(f"{where}: a dynamic import whose arguments the probe cannot run")
    return Refused(f"{where}: an import that stops with an error")


def attempt(tree: Path, action: Callable[[], object], fallback: str) -> object:
    """Run ``action``, turning any error into a fixed refusal."""
    try:
        return action()
    except (Exception, SystemExit) as error:
        raise refusal(tree, error, fallback) from None


def resolved(node: ast.expr, names: dict[str, Any]) -> object:
    """The value of a name or of a dotted attribute of a name in ``names`` (or Python's built-in names), or ``UNSET`` when it has none there. An
    attribute is read as the object holds it (``inspect.getattr_static``), so no code of the snapshot runs: never a module's ``__getattr__``."""
    if isinstance(node, ast.Name):
        return names.get(node.id, inspect.getattr_static(builtins, node.id, UNSET))
    if isinstance(node, ast.Attribute):
        owner = resolved(node.value, names)
        return UNSET if owner is UNSET else inspect.getattr_static(owner, node.attr, UNSET)
    return UNSET


def is_importer(value: object) -> bool:
    return any(value is importer for importer in IMPORTERS)


def holds_importer(value: object) -> bool:
    """Whether ``value`` is an import function or a module that holds one by its name (``importlib``, ``builtins``), read as the module holds it
    (``inspect.getattr_static``), never through its ``__getattr__``."""
    return is_importer(value) or (
        isinstance(value, types.ModuleType) and any(is_importer(inspect.getattr_static(value, name, None)) for name in IMPORTER_NAMES)
    )


def nodes(module: ast.Module) -> Iterator[tuple[ast.AST, bool]]:
    """Each node of ``module`` and whether it stands inside a function or a lambda, whose body an import does not run."""
    pending: list[tuple[ast.AST, bool]] = [(module, False)]
    while pending:
        node, inside = pending.pop()
        yield node, inside
        nested = inside or isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda))
        pending += [(child, nested) for child in ast.iter_child_nodes(node)]


def run_statement(tree: Path, node: ast.stmt, module: types.ModuleType, names: dict[str, Any], scratch: Path, fallback: str) -> dict[str, Any]:
    """Run the one statement ``node`` with Python (``runpy``) in the names ``names`` of ``module``, as part of its package, and return the names after
    it; any error is a fixed refusal by ``fallback``."""
    script = scratch / "statement.py"
    script.write_text(ast.unparse(ast.Module(body=[node], type_ignores=[])) + "\n")
    package = module.__name__ if "__path__" in vars(module) else module.__name__.rpartition(".")[0]
    return cast(dict[str, Any], attempt(tree, lambda: runpy.run_path(str(script), init_globals=names, run_name=f"{package}.__probe__"), fallback))


Position = tuple[int, int]


def position(node: ast.AST) -> Position:
    return getattr(node, "lineno", 0), getattr(node, "col_offset", 0)


def module_scope(module: ast.Module) -> Iterator[ast.AST]:
    """Each node that runs when the module is imported: the module's statements and those of its branches, loops and blocks, with their expressions;
    never the body of a function, a lambda or a class."""
    pending: list[ast.AST] = [module]
    while pending:
        node = pending.pop()
        yield node
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            pending += list(ast.iter_child_nodes(node))


def bound_names(node: ast.AST) -> list[str]:
    """The names that a module statement or expression binds as a value other than an alias: assignment and loop targets, ``with`` and ``except`` names,
    walrus targets, functions, classes and deleted names."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return [node.name]
    if isinstance(node, ast.ExceptHandler) and node.name:
        return [node.name]
    if isinstance(node, ast.TypeAlias) and isinstance(node.name, ast.Name):
        return [node.name.id]
    targets: list[ast.AST] = []
    if isinstance(node, ast.Assign):
        targets = list(node.targets)
    elif isinstance(node, (ast.AnnAssign, ast.AugAssign, ast.NamedExpr, ast.For, ast.AsyncFor)):
        targets = [node.target]
    elif isinstance(node, ast.withitem) and node.optional_vars is not None:
        targets = [node.optional_vars]
    elif isinstance(node, ast.Delete):
        targets = list(node.targets)
    return [name for target in targets for name in target_names(target)]


def target_names(target: ast.AST) -> list[str]:
    """The names that an assignment target binds: a name, or the names of a tuple, list or starred target; an attribute or a subscript binds none."""
    if isinstance(target, ast.Name):
        return [target.id]
    if isinstance(target, (ast.Tuple, ast.List)):
        return [name for item in target.elts for name in target_names(item)]
    if isinstance(target, ast.Starred):
        return target_names(target.value)
    return []


SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)


def outer_parts(node: ast.AST) -> list[ast.AST]:
    """The parts of the function, lambda, class or comprehension ``node`` that Python evaluates in the scope around it, where it is defined:
    decorators, default values, annotations, a class's bases and keywords and a comprehension's first iterable."""
    if isinstance(node, ast.ClassDef):
        return [*node.decorator_list, *node.bases, *node.keywords]
    if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
        return [node.generators[0].iter]
    if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        return []
    given = node.args
    every = [*given.posonlyargs, *given.args, *given.kwonlyargs, *(each for each in (given.vararg, given.kwarg) if each is not None)]
    parts: list[ast.AST] = [*given.defaults, *(each for each in given.kw_defaults if each is not None), *(each.annotation for each in every if each.annotation)]
    if not isinstance(node, ast.Lambda):
        parts += [*node.decorator_list, *([node.returns] if node.returns else [])]
    return parts


def scopes(module: ast.Module) -> dict[int, ast.AST]:
    """The scope of each node of ``module`` by the node's ``id``: the innermost function, lambda, class or comprehension that holds it (a function's
    or class's own name is bound in the scope around it, and so is each part that Python evaluates there, ``outer_parts``), else the module."""
    found: dict[int, ast.AST] = {}
    outer: dict[int, ast.AST] = {}
    pending: list[tuple[ast.AST, ast.AST]] = [(module, module)]
    while pending:
        node, scope = pending.pop()
        scope = outer.get(id(node), scope)
        found[id(node)] = scope
        if isinstance(node, SCOPES):
            outer |= {id(part): scope for part in outer_parts(node)}
        pending += [(child, node if isinstance(node, SCOPES) else scope) for child in ast.iter_child_nodes(node)]
    return found


def binding_sites(module: ast.Module) -> Iterator[tuple[Position, str, bool, ast.AST, bool]]:
    """Every place in ``module``, at any scope, that binds or deletes a name: the place, the name, whether it deletes, its scope (``scopes``) and
    whether an import statement binds it."""
    held = scopes(module)
    for node in ast.walk(module):
        names: list[str] = []
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            names = [alias.asname or alias.name.partition(".")[0] for alias in node.names]
        elif isinstance(node, ast.comprehension):
            names = target_names(node.target)
        elif isinstance(node, ast.arg):
            names = [node.arg]
        elif isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name:
            names = [node.name]
        elif isinstance(node, ast.MatchMapping) and node.rest:
            names = [node.rest]
        else:
            names = bound_names(node)
        for name in names:
            yield position(node), name, isinstance(node, ast.Delete), held[id(node)], isinstance(node, (ast.Import, ast.ImportFrom))


def importer_aliases(module: ast.Module) -> set[str]:
    """The names that an import statement of ``module`` binds, at any scope, to an import function or a module that holds one (``importlib``,
    ``builtins``): each is bound once, as a name of ``IMPORT_NAMES`` is."""
    found: set[str] = set()
    for node in ast.walk(module):
        if isinstance(node, ast.Import):
            found |= {alias.asname or alias.name for alias in node.names if alias.name in IMPORTER_MODULES}
        elif isinstance(node, ast.ImportFrom) and node.module in IMPORTER_MODULES and not node.level:
            found |= {alias.asname or alias.name for alias in node.names if alias.name in IMPORTER_NAMES}
    return found


def refuse_rebinding(relative: str, module: ast.Module, aliases: set[str]) -> None:
    """Refuse, by its line, for a name of ``IMPORT_NAMES`` or of ``aliases``: the first binding of ``__import__``, any deletion, a second binding in one
    scope and a binding in a function, lambda, class or comprehension by anything but an import statement. Two scopes that each import the name once
    hold their own binding, which the call in each meets."""
    seen: set[tuple[int, str]] = set()
    for where, name, deletes, scope, imported in sorted(binding_sites(module), key=lambda site: site[0]):
        if name not in IMPORT_NAMES | aliases:
            continue
        if deletes or name == "__import__" or (id(scope), name) in seen or (scope is not module and not imported):
            raise Refused(f"{relative}:{where[0]}: {REBOUND}")
        seen.add((id(scope), name))


class Bindings:
    """The value of each module name at each place of the module: the bindings of its module statements in order, and the module's names at the end for
    a name that no module statement binds."""

    def __init__(self, final: dict[str, Any]) -> None:
        self.final = final
        self.timeline: dict[str, list[tuple[Position, object]]] = {}
        self.known: dict[str, list[dict[str, Any]]] = {}

    def bind(self, name: str, where: Position, value: object) -> None:
        self.timeline.setdefault(name, []).append((where, value))

    def at(self, where: Position) -> dict[str, Any]:
        """The names as they stand when the statement at ``where`` runs; a name bound only later is unbound there (Python's built-in names then apply)."""
        names = {name: value for name, value in self.final.items() if name not in self.timeline}
        for name, bindings in self.timeline.items():
            earlier = [value for place, value in bindings if place < where]
            if earlier:
                names[name] = earlier[-1]
        return names

    def of(self, name: str, where: Position) -> dict[str, Any]:
        """The one name ``name`` of ``at(where)``, without a copy of every other name of the module."""
        if name not in self.timeline:
            return {name: self.final[name]} if name in self.final else {}
        earlier = [value for place, value in self.timeline[name] if place < where]
        return {name: earlier[-1]} if earlier else {}

    def every(self, name: str) -> list[dict[str, Any]]:
        """The one name ``name`` at the end and at each binding of the module, each different answer once: a call inside a function runs later, under any
        of them. The walk asks only after the last binding is known."""
        if name not in self.known:
            places = sorted({place for bindings in self.timeline.values() for place, _ in bindings}) if name in self.timeline else []
            found = [{name: self.final[name]} if name in self.final else {}, *(self.of(name, (line, column + 1)) for line, column in places)]
            self.known[name] = list({id(view[name]) if view else None: view for view in found}.values())
        return self.known[name]


def root_name(node: ast.AST) -> str | None:
    """The name that a name or a dotted attribute of a name starts with, the only one that ``resolved`` reads; None for every other node."""
    while isinstance(node, ast.Attribute):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def enclosing(node: ast.AST, held_by: dict[int, ast.AST], local: dict[int, dict[str, Any]]) -> dict[str, Any]:
    """The names that the import statements of each function, lambda, class or comprehension around ``node`` bind, the innermost winning, as Python's
    scope rules give them: a class body's names only to the class body itself, never to a function, lambda or comprehension inside it. A call meets
    these before the module's names, and never the local imports of another function."""
    chain: list[ast.AST] = []
    scope = held_by.get(id(node))
    while scope is not None and not isinstance(scope, ast.Module):
        chain.append(scope)
        scope = held_by.get(id(scope))
    names: dict[str, Any] = {}
    for owner in reversed(chain):
        if not isinstance(owner, ast.ClassDef) or owner is chain[0]:
            names |= local.get(id(owner), {})
    return names


def walk(tree: Path, relative: str, module: types.ModuleType, scratch: Path) -> None:
    """Run every import statement and every call of an import function of the file ``relative`` with Python, each call judged by the binding of its
    function at the call, and refuse each form that the walk cannot replay."""
    source = ast.parse((tree / relative).read_bytes(), relative)
    names = dict(vars(module))
    found = sorted(nodes(source), key=lambda pair: position(pair[0]))
    scope = {id(node) for node in module_scope(source)}
    held_by = scopes(source)
    bindings = Bindings(names)
    imported: set[str] = set()
    local: dict[int, dict[str, Any]] = {}
    for node, _ in found:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            after = run_statement(tree, node, module, names | enclosing(node, held_by, local), scratch, f"{relative}:{node.lineno}")
            aliased = {name: after.get(name, UNSET) for name in (alias.asname or alias.name.partition(".")[0] for alias in node.names)}
            if held_by[id(node)] is source:
                names |= after
            else:
                local.setdefault(id(held_by[id(node)]), {}).update(aliased)
            imported |= {name for name, value in aliased.items() if holds_importer(value)}
            if id(node) in scope:
                for alias in node.names:
                    bound = alias.asname or alias.name.partition(".")[0]
                    bindings.bind(bound, position(node), after.get(bound, UNSET))
        elif id(node) in scope:
            value = node.value if isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(node.value, (ast.Name, ast.Attribute)) else None
            for bound in bound_names(node):
                simple = value is not None and not isinstance(node, ast.Delete)
                bindings.bind(bound, position(node), resolved(value, bindings.at(position(node))) if simple and value is not None else UNSET)
    held = {name for name, timeline in bindings.timeline.items() if any(holds_importer(value) for _, value in timeline)}
    refuse_rebinding(relative, source, held | imported | importer_aliases(source))
    calls = {id(node.func) for node, _ in found if isinstance(node, ast.Call)}
    owners = {id(node.value) for node, _ in found if isinstance(node, ast.Attribute)}
    aliases = {
        id(node.value)
        for node, _ in found
        if id(node) in scope and isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(node.value, (ast.Name, ast.Attribute))
    }
    for node, inside in found:
        place = f"{relative}:{getattr(node, 'lineno', 0)}"
        root = root_name(node.func if isinstance(node, ast.Call) else node)
        views: list[dict[str, Any]] = []
        if root is not None:
            around = enclosing(node, held_by, local)
            views = [view | around for view in (bindings.every(root) if inside else [bindings.of(root, position(node))])]
        if isinstance(node, ast.Constant) and node.value in IMPORTER_NAMES:
            raise Refused(f"{place}: an import function named as text, which the probe cannot replay")
        read = isinstance(node, (ast.Name, ast.Attribute)) and isinstance(node.ctx, ast.Load)
        as_value = read and id(node) not in calls and (inside or id(node) not in aliases)
        if as_value and any(is_importer(resolved(cast(ast.expr, node), view)) for view in views):
            raise Refused(f"{place}: an import function used as a value, which the probe cannot replay")
        if as_value and id(node) not in owners and any(holds_importer(resolved(cast(ast.expr, node), view)) for view in views):
            raise Refused(f"{place}: the module of an import function used as a value, which the probe cannot replay")
        if isinstance(node, ast.Call):
            importer = next((answer for view in views if is_importer(answer := resolved(node.func, view))), None)
            if importer is not None:
                call = ast.Call(func=ast.Name(id="probe_importer", ctx=ast.Load()), args=node.args, keywords=node.keywords)
                ast.copy_location(call, node)
                run_statement(tree, ast.Expr(value=call), module, names | enclosing(node, held_by, local) | {"probe_importer": importer}, scratch, place)


def loaded(tree: Path) -> dict[str, types.ModuleType]:
    """Each file of the snapshot that a loaded module comes from, with its module."""
    found: dict[str, types.ModuleType] = {}
    for module in list(sys.modules.values()):
        filename = getattr(module, "__file__", None)
        if filename and Path(filename).resolve().is_relative_to(tree):
            found[Path(filename).resolve().relative_to(tree).as_posix()] = module
    return found


def probe(tree: Path, start: str, failure: BaseException | None, scratch: Path) -> list[str]:
    """Every file of the snapshot ``tree`` that Python loaded for the module file ``start`` (whose import stopped with ``failure``, if it did) and for every
    import of each loaded file; ``scratch`` holds the statement that runs."""
    if failure is not None:
        raise refusal(tree, failure, f"{start}:0")
    scanned: set[str] = set()
    while pending := sorted(set(loaded(tree)) - scanned):
        for relative in pending:
            scanned.add(relative)
            if relative.endswith(".py"):
                walk(tree, relative, loaded(tree)[relative], scratch)
    return sorted(scanned | {start})


def main(root: str, start: str, failure: BaseException | None, output: TextIO) -> int:
    """Write the files that Python loads for ``start`` of the snapshot ``root``, or the refusal, as JSON to ``output``."""
    tree = Path(root).resolve()
    warnings.simplefilter("error", SyntaxWarning)
    try:
        with tempfile.TemporaryDirectory(prefix="import_probe_") as scratch:
            answer: dict[str, object] = {"loaded": probe(tree, start, failure, Path(scratch))}
    except Refused as refused:
        answer = {"refused": str(refused)}
    output.write(json.dumps(answer))
    return 0
