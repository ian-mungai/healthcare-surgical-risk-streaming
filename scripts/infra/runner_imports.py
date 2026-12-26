"""The third-party imports of the native host runners, found without running them, and the packages that the runner checkout's lock files pin.

The host process of a runner (``tests/e2e/silver_signals.py``, ``silver_hypotension.py``, ``gold_dimensions.py`` and ``stream_host.py``) imports the
repository's own modules (``scripts``, ``spark``, ``replay``, ``features``, ``casefile``, ``tests``) and, through them, a few packages. The Spark and Avro
code that the runners start runs in containers (``python -m spark.jobs...`` inside the image), so it is not in the host process. ``closure`` follows every
import, absolute or relative and at any depth of a file, from the entry files through the repository's own files that the source holds. The result is the
top-level names that are neither the standard library nor the repository, with the files that import them.

A ``Source`` is where the files are read from: the disk (``DiskSource``), or the files of one commit with the text of the files being placed laid over them
(``OverlaySource``), so that the check of a placement reads the exact bytes that are sent and the exact files that the deploy archived.
"""

from __future__ import annotations

import ast
import functools
import importlib.metadata
import re
import sys
import warnings
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from scripts.infra.strict_reply import is_file

FIRST_PARTY = ("spark", "scripts", "features", "orchestration", "replay", "casefile", "tests")
DYNAMIC_CALLS = ("spec_from_file_location", "import_module", "__import__")
LOCKED_LINE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]*\])?==", re.MULTILINE)
# A runner that loads a module at run time by its path: the module's file is read as part of the runner's imports, and no other file under tests/e2e/ may do it.
LOADED_BY_PATH = {"tests/e2e/stream_host.py": ("ansible/roles/compose_stack/library/kafka_topics.py",)}


class Source(Protocol):
    def read(self, relative: str) -> str | None:
        """The text of the file at a path relative to the repository's root, or None when the source holds no such file."""


@dataclass
class DiskSource:
    root: Path

    def read(self, relative: str) -> str | None:
        path = self.root / relative
        return path.read_text() if is_file(path) else None


@dataclass
class OverlaySource:
    """The files of ``base`` with ``overlay`` laid over them: a path in the overlay is read from the overlay, even when ``base`` has none."""

    base: Source
    overlay: Mapping[str, str]

    def read(self, relative: str) -> str | None:
        if relative in self.overlay:
            return self.overlay[relative]
        return self.base.read(relative)


@dataclass
class Closure:
    files: set[str] = field(default_factory=set)
    third_party: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    dynamic: set[str] = field(default_factory=set)
    missing: list[str] = field(default_factory=list)
    unreadable: list[str] = field(default_factory=list)


def module_file(source: Source, module: str) -> str | None:
    base = "/".join(module.split("."))
    for candidate in (f"{base}.py", f"{base}/__init__.py"):
        if source.read(candidate) is not None:
            return candidate
    return None


def module_files(source: Source, module: str) -> list[str]:
    """The files that importing ``module`` runs: its own file (or its package's ``__init__``) and the ``__init__`` of each package above it.
    Empty when the module has no file."""
    if module_file(source, module) is None:
        return []
    parts = module.split(".")
    return [path for end in range(1, len(parts) + 1) if (path := module_file(source, ".".join(parts[:end]))) is not None]


def absolute_module(file: str, level: int, module: str | None) -> str | None:
    """The dotted name that a relative import of ``file`` means, or None when it climbs out of the repository. ``level`` 1 is the file's own package."""
    package = file.split("/")[:-1]
    keep = len(package) - (level - 1)
    if keep < 0:
        return None
    return ".".join([*package[:keep], *([module] if module else [])])


def guard_value(test: ast.expr, guards: set[str]) -> bool | None:
    """What a test is at run time when ``typing.TYPE_CHECKING``, which is False there, decides it; None when it does not. ``guards`` holds the bare names
    under which the file may read it."""
    if isinstance(test, ast.Name | ast.Attribute):
        guarded = test.id in guards if isinstance(test, ast.Name) else test.attr == "TYPE_CHECKING"
        return False if guarded else None
    if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
        value = guard_value(test.operand, guards)
        return None if value is None else not value
    if isinstance(test, ast.BoolOp):
        values = [guard_value(item, guards) for item in test.values]
        decides = isinstance(test.op, ast.Or)
        return decides if decides in values else None if None in values else not decides
    return None


def type_only_nodes(tree: ast.AST) -> set[ast.AST]:
    """Each node, at any depth, of a branch of an ``if`` or a loop that never runs because of ``TYPE_CHECKING`` (``guard_value``): only a type checker reads
    it, so it binds no name and imports nothing at run time."""
    imports = (node for node in ast.walk(tree) if isinstance(node, ast.ImportFrom))
    guards = {"TYPE_CHECKING"} | {alias.asname or alias.name for node in imports for alias in node.names if alias.name == "TYPE_CHECKING"}
    skipped: set[ast.AST] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.If | ast.While) and (value := guard_value(node.test, guards)) is not None:
            skipped.update(item for statement in (node.orelse if value else node.body) for item in ast.walk(statement))
    return skipped


def imported_names(tree: ast.AST, file: str) -> list[tuple[str | None, list[str], bool]]:
    """Each import of a file at any depth, with a relative one resolved against the file's own package: its module (None for one that leaves the repository),
    the names that a ``from`` import takes from it and whether it can run, which one that only a type checker reads cannot (``type_only_nodes``)."""
    found: list[tuple[str | None, list[str], bool]] = []
    skipped = type_only_nodes(tree)
    for node in ast.walk(tree):
        runs = node not in skipped
        if isinstance(node, ast.Import):
            found += [(alias.name, [], runs) for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = [alias.name for alias in node.names]
            if node.level == 0 and node.module:
                found.append((node.module, names, runs))
            elif node.level > 0:
                found.append((absolute_module(file, node.level, node.module), names, runs))
    return found


def uses_dynamic_import(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            function = node.func
            name = function.attr if isinstance(function, ast.Attribute) else function.id if isinstance(function, ast.Name) else ""
            if name in DYNAMIC_CALLS:
                return True
    return False


@functools.lru_cache(maxsize=1024)
def parsed(text: str, file: str) -> ast.AST | None:
    """The syntax tree of a file, or None when the text is not valid Python: it must compile, which also refuses what only the parser accepts (a ``return``
    outside a function). The code is never run. The text of an error or a warning is never kept or shown: it can hold a line of the file."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            compile(text, file, "exec", dont_inherit=True)
            return ast.parse(text, file)
    except SyntaxError, ValueError, RecursionError, MemoryError:
        return None


def top_level_statements(statements: Sequence[ast.AST]) -> Iterator[ast.AST]:
    """Each statement that runs when a module is imported: the file's own statements and those nested in an ``if``, ``try``, ``with`` or loop, but not the
    body of a function or a class."""
    for node in statements:
        yield node
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            for part in ("body", "orelse", "finalbody", "handlers"):
                yield from top_level_statements(getattr(node, part, []))


def target_names(target: ast.AST | None, context: type[ast.expr_context] = ast.Store) -> set[str]:
    """The bare names that a target stores, or with ``ast.Del`` removes. An attribute or an item of a name leaves the name as it was."""
    return {node.id for node in ast.walk(target) if isinstance(node, ast.Name) and isinstance(node.ctx, context)} if target is not None else set()


def sibling_module(path: str) -> str:
    return path.removesuffix(".py").replace("/", ".")


def all_mentions(tree: ast.AST) -> int:
    """How often any identifier or string of a syntax tree is ``__all__`` or a dotted name that starts with it, whatever construct holds it."""
    values = (value for node in ast.walk(tree) for _, value in ast.iter_fields(node))
    items = (item for value in values for item in (value if isinstance(value, list) else [value]))
    return sum(isinstance(item, str) and item.split(".")[0] == "__all__" for item in items)


def plain_all(tree: ast.AST | None) -> list[str] | None:
    """The entries of a module's ``__all__`` when its one mention of that name is a plain top-level ``__all__ = [...]`` or ``(...)`` of string literals;
    otherwise None."""
    if not isinstance(tree, ast.Module) or all_mentions(tree) != 1:
        return None
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "__all__":
            if not isinstance(node.value, ast.List | ast.Tuple):
                return None
            listed = [element.value for element in node.value.elts if isinstance(element, ast.Constant) and isinstance(element.value, str)]
            return listed if len(listed) == len(node.value.elts) else None
    return None


def plain_targets(target: ast.expr) -> set[str]:
    """The bare names that the target of a plain assignment binds, also inside a tuple, a list or a starred item."""
    if isinstance(target, ast.Name):
        return {target.id}
    if isinstance(target, ast.Starred):
        return plain_targets(target.value)
    return set().union(*(plain_targets(item) for item in target.elts)) if isinstance(target, ast.Tuple | ast.List) else set()


def unconditional_names(source: Source, tree: ast.Module, file: str, siblings: Mapping[str, str], seen: frozenset[str]) -> set[str]:
    """The names that a probe binds by a statement of its own top level: a ``def``, a ``class``, a plain assignment or an import, less those that a later such
    ``del`` removes. A binding inside any other statement and a walrus bind nothing here. A name that a ``from`` import takes from another probe counts only
    when that probe binds it in the same way (``probe_names``). A star import of a repository module gives every name of it."""
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            names |= set().union(*(plain_targets(target) for target in node.targets))
        elif isinstance(node, ast.Import):
            names |= {alias.asname or alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            sibling = node.module if not node.level and node.module in siblings else None
            held = probe_names(source, siblings[sibling], siblings, seen) if sibling else None
            for alias in node.names:
                if alias.name != "*":
                    if held is None or alias.name in held:
                        names.add(alias.asname or alias.name)
                    continue
                target = absolute_module(file, node.level, node.module) if node.level else node.module
                if not node.level and target and target in siblings:
                    names |= star_names(source, siblings[target], siblings, seen)
                elif target and target.split(".")[0] in FIRST_PARTY:
                    names |= exported_names(source, target)[0] - {"__all__"}
        elif isinstance(node, ast.Delete):
            names -= set().union(*(target_names(target, ast.Del) for target in node.targets))
    return names


def probe_names(source: Source, path: str, siblings: Mapping[str, str], seen: frozenset[str]) -> set[str]:
    """The names that the probe at ``path`` is shown to bind (``unconditional_names``), and none when it cannot be read or is already being read, because a
    cycle of imports shows nothing."""
    text = None if path in seen else source.read(path)
    tree = parsed(text, path) if text is not None else None
    return unconditional_names(source, tree, path, siblings, seen | {path}) if isinstance(tree, ast.Module) else set()


def star_names(source: Source, path: str, siblings: Mapping[str, str], seen: frozenset[str] = frozenset()) -> set[str]:
    """The names that ``from <sibling> import *`` takes from the sibling at ``path``: the entries of its ``plain_all`` that it binds unconditionally, and none
    when it has no such ``__all__``, because ``star_problems`` refuses that import. ``seen`` ends a read of probes that take from each other."""
    text = source.read(path)
    tree = parsed(text, path) if text is not None else None
    listed = plain_all(tree)
    if not isinstance(tree, ast.Module) or listed is None or path in seen:
        return set()
    return set(listed) & unconditional_names(source, tree, path, siblings, seen | {path})


def exported_names(
    source: Source, module: str, seen: frozenset[str] = frozenset(), siblings: Mapping[str, str] | None = None, typed: bool = False
) -> tuple[set[str], bool]:
    """The names that a module's file defines or imports at its top level, and whether other names may exist that this read cannot list: a star import of a
    module that is not the repository's own or that has no readable file, and a module ``__getattr__``. An annotation with no value defines no name, and a
    ``del`` that is the file's own statement removes the names bound before it. What only a type checker reads (``type_only_nodes``) counts only when ``typed``,
    which is for an import that is itself only read. ``siblings`` (see ``sibling_problems``) answers a star import by a bare name."""
    siblings = siblings or {}
    file = module_file(source, module)
    text = source.read(file) if file is not None else None
    tree = parsed(text, file or module) if text is not None else None
    if file is None or tree is None or module in seen:
        return set(), True
    names: set[str] = set()
    open_ended = False
    own = tree.body if isinstance(tree, ast.Module) else []
    skipped = set() if typed else type_only_nodes(tree)
    for node in top_level_statements(own):
        if node in skipped:
            continue
        if isinstance(node, ast.Import):
            names |= {alias.asname or alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name != "*":
                    names.add(alias.asname or alias.name)
                    continue
                target = absolute_module(file, node.level, node.module) if node.level else node.module
                if not node.level and target and target in siblings:
                    more, wide = star_names(source, siblings[target], siblings), False
                elif target and target.split(".")[0] in FIRST_PARTY:
                    more, wide = exported_names(source, target, seen | {module}, typed=typed)
                else:
                    more, wide = set(), True
                names |= more - {"__all__"}
                open_ended = open_ended or wide
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            names.add(node.name)
            open_ended = open_ended or node.name == "__getattr__"
        elif isinstance(node, ast.TypeAlias):
            names |= target_names(node.name)
        elif isinstance(node, ast.Assign):
            names |= set().union(*(target_names(target) for target in node.targets))
        elif isinstance(node, ast.AugAssign | ast.For | ast.AsyncFor) or (isinstance(node, ast.AnnAssign) and node.value is not None):
            names |= target_names(node.target)
        elif isinstance(node, ast.With | ast.AsyncWith):
            names |= set().union(*(target_names(item.optional_vars) for item in node.items))
        elif isinstance(node, ast.Delete) and node in own:
            names -= set().union(*(target_names(target, ast.Del) for target in node.targets))
    return names, open_ended


def imports_reach(source: Source, start: str, goal: str, siblings: Mapping[str, str]) -> bool:
    """Whether the probe at ``start`` is ``goal``, or imports it, directly or through other probes, by any import at any depth that can run."""
    pending: list[str] = [start]
    seen: set[str] = set()
    while pending:
        path = pending.pop()
        if path == goal:
            return True
        if path in seen:
            continue
        seen.add(path)
        text = source.read(path)
        tree = parsed(text, path) if text is not None else None
        if tree is not None:
            pending += [siblings[top] for module, _, runs in imported_names(tree, path) if runs and (top := (module or "").partition(".")[0]) in siblings]
    return False


def listed_import_problems(source: Source, file: str, tree: ast.AST, siblings: Mapping[str, str]) -> list[str]:
    """One line for each entry of the ``plain_all`` of ``file`` that a ``from`` import that runs when ``file`` is imported, also one nested in a ``try``,
    ``if``, ``with`` or loop, takes from a probe that is not shown to bind it (``probe_names``), so the import can fail. An entry is named by its position."""
    listed = plain_all(tree)
    if not isinstance(tree, ast.Module) or listed is None:
        return []
    problems: list[str] = []
    skipped = type_only_nodes(tree)
    for node in top_level_statements(tree.body):
        if node not in skipped and isinstance(node, ast.ImportFrom) and not node.level and (module := node.module or "") in siblings:
            held = probe_names(source, siblings[module], siblings, frozenset({file}))
            problems += [
                f"{file}: entry {listed.index(bound) + 1} of its __all__ is taken from the probe {module}, "
                "which is not shown to bind it by an unconditional top-level statement"
                for alias in node.names
                if alias.name != "*" and (bound := alias.asname or alias.name) in listed and alias.name not in held
            ]
    return problems


def star_problems(source: Source, file: str, sibling: str, siblings: Mapping[str, str]) -> list[str]:
    """One line for each reason why ``from <sibling> import *`` in ``file`` is refused. It is accepted only when the sibling does not import ``file`` again,
    directly or through other probes (a star import from a module that is not fully imported takes only what it holds so far), has a ``plain_all`` and binds
    each entry of it unconditionally (``unconditional_names``). An entry is named by its position: its text is source text and is never shown."""
    path = siblings[sibling]
    text = source.read(path)
    tree = parsed(text, path) if text is not None else None
    refused = f"{file}: a star import of the probe {sibling} is refused:"
    if imports_reach(source, path, file, siblings):
        return [f"{refused} it is on an import cycle among the probes"]
    listed = plain_all(tree)
    if not isinstance(tree, ast.Module) or listed is None:
        return [f"{refused} it needs one __all__, a plain top-level list or tuple of string literals, and no other mention of that name"]
    bound = unconditional_names(source, tree, path, siblings, frozenset({path}))
    return [
        f"{refused} entry {position} of its __all__ is not bound by an unconditional top-level def, class, plain assignment or import"
        for position, name in enumerate(listed, 1)
        if name not in bound
    ]


def sibling_problems(source: Source, siblings: Mapping[str, str]) -> list[str]:
    """One line for each import that a sibling file cannot make or answer. ``siblings`` maps the bare name by which they import each other to each one's path.
    A sibling runs on its own and belongs to no package, so a relative import in it fails, at any depth of the file. A sibling is a module and not a package,
    so it has no submodule; a name that a ``from`` import takes from it must be one that this read lists at its top level, including what it takes from another
    sibling, so a name that only a star import from outside the repository and the siblings or a module ``__getattr__`` could give is refused. A name that is
    bound only for a type checker counts only for an import that is itself only read (``exported_names``). A ``from`` import that can run is refused when the
    sibling imports the file again, directly or through other probes, because the name may not be bound yet; a star import of it must pass ``star_problems``,
    and an ``__all__`` entry that a file takes from it must pass ``listed_import_problems``. A file that is not there or is not valid Python is left to
    ``closure``, which reports it."""
    problems: list[str] = []
    for file in sorted(siblings.values()):
        text = source.read(file)
        tree = parsed(text, file) if text is not None else None
        if tree is None:
            continue
        if any(isinstance(node, ast.ImportFrom) and node.level > 0 for node in ast.walk(tree)):
            problems.append(f"{file}: a probe runs on its own, so its relative import fails in the image")
        problems += listed_import_problems(source, file, tree, siblings)
        for module, names, runs in imported_names(tree, file):
            sibling, _, below = (module or "").partition(".")
            if sibling not in siblings:
                continue
            if below:
                problems.append(f"{file}: {module} cannot be imported: the probe {sibling} is a module, not a package")
                continue
            held = exported_names(source, sibling_module(siblings[sibling]), siblings=siblings, typed=not runs)[0]
            problems += [f"{file}: the probe {sibling} has no name {name} at its top level" for name in names if name != "*" and name not in held]
            if "*" in names:
                problems += star_problems(source, file, sibling, siblings)
            elif names and runs and imports_reach(source, siblings[sibling], file, siblings):
                problems.append(f"{file}: a from import of the probe {sibling} is refused: it is on an import cycle among the probes")
    return list(dict.fromkeys(problems))


def closure(source: Source, entries: Sequence[str]) -> Closure:
    result = Closure()
    pending = list(entries)
    while pending:
        file = pending.pop()
        if file in result.files:
            continue
        text = source.read(file)
        if text is None:
            result.missing.append(f"{file}: the file is not there")
            continue
        result.files.add(file)
        tree = parsed(text, file)
        if tree is None:
            result.unreadable.append(f"{file}: the file is not valid Python, so its imports cannot be read")
            continue
        if uses_dynamic_import(tree):
            result.dynamic.add(file)
        for module, names, runs in imported_names(tree, file):
            if module is None:
                result.missing.append(f"{file}: a relative import leaves the repository")
                continue
            top = module.split(".")[0]
            if top in FIRST_PARTY or module == "":
                targets = module_files(source, module) if module else []
                if not targets and module:
                    result.missing.append(f"{file}: {module} has no file")
                exports = exported_names(source, module, typed=not runs) if targets else None
                for name in names:
                    sub = module_files(source, f"{module}.{name}" if module else name)
                    targets += sub
                    if name == "*" or sub:
                        continue
                    if module == "":
                        result.missing.append(f"{file}: {name} has no file")
                    elif exports is not None and name not in exports[0] and not exports[1]:
                        result.missing.append(f"{file}: {module} has no name {name} and no submodule of that name")
                pending += targets
            elif top not in sys.stdlib_module_names:
                result.third_party[top].add(file)
    return result


def normalized(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def locked_distributions(texts: list[str]) -> set[str]:
    """The names of the distributions that the lock files pin, in the one form that pip compares."""
    return {normalized(match.group(1)) for text in texts for match in LOCKED_LINE.finditer(text)}


def unlocked(third_party: dict[str, set[str]], locked: set[str], distributions: dict[str, list[str]] | None = None) -> list[str]:
    """One line for each top-level name whose distribution the lock files do not pin, with the files that import it.
    A name that no installed distribution provides is refused too: the lock files could not install it either."""
    providers = distributions if distributions is not None else importlib.metadata.packages_distributions()
    problems: list[str] = []
    for name, files in sorted(third_party.items()):
        names = {normalized(distribution) for distribution in providers.get(name, [])}
        where = ", ".join(sorted(files)[:3])
        if not names:
            problems.append(f"{name}: no distribution is known for it (imported by {where})")
        elif not names & locked:
            problems.append(f"{name}: {sorted(names)} is not in the lock files (imported by {where})")
    return problems
