"""Every way that code in scope ends maps to a row of the one closed result table, and every row of the table is used (owner, Dec 5 2026: "Error messages use
one closed result table"; ``scripts/results.py``).

The tests read the source by its syntax tree and never run a command body. The scope is the code of the operator commands, the Spark jobs and their launcher,
the replay service and the Dagster ops (``ROOTS``).

Failure modes covered here:
- A ``raise`` of a class that neither the class itself nor a base class of it maps to a row (``results.RAISED``), so the boundary could only guess its row.
- A ``SystemExit``, ``sys.exit``, ``os._exit``, ``exit`` or ``quit``, under any imported name, whose argument is not provably a status of a row: a text, which
  the boundary drops or Python prints, a local name or any other value. A use of an exit that is no call, as an alias made by assignment.
- A ``raise`` of an f-string made only of the module's own names (fixed advice that names a constant list), whose text is no row's advice, so the boundary
  ends it with the row of its class and the advice is lost.
- A text of a module's closed list of refusals (``REFUSALS``) that no row holds.
- A fixed text that a check returns (a function named for a problem, a refusal or a reason), which no row holds.
- A ``.coded(...)`` refusal whose code is no row.
- A ``show``, ``show_now`` or ``keep_codes`` of a code that is no row, a job's row (``f"{JOB}_..."``) that the table lacks, or a family of job rows that some
  job lacks.
- A row that no code path uses: a code, an advice, a job family, a notice, a refusal or a class that nothing in scope names any more. A row whose advice only
  ends in a text that code names elsewhere is not used. A replay's own row of a shared cause is not used when nothing that the replay service imports names
  the cause.
"""

from __future__ import annotations

import ast
import builtins
import importlib
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from collections.abc import Callable, Collection, Iterator, Sequence
from pathlib import Path
from unittest import mock

import yaml

from scripts import results
from scripts.ingestion.notice import Code, Notice, Refusal, Subject, render
from scripts.stack.job_workloads import JOB_WORKLOADS, refusal_of
from spark.preconditions import BOTH_CODE, PROPERTY_CODES
from spark.split_table import CODES_OF_THE_JOB

ROOT = Path(__file__).resolve().parents[2]
ROOTS = (
    "scripts/stack",
    "scripts/infra",
    "scripts/evidence",
    "scripts/ingestion",
    "scripts/images",
    "scripts/sample",
    "scripts/held_output.py",
    "scripts/operator_output.py",
    "scripts/process.py",
    "scripts/aws_cli.py",
    "replay/service",
    "orchestration/surgical_risk",
    "spark",
)
SHOWING = frozenset({"show", "show_now", "show_row"})
# The iterator protocol's end, which no command ends with: ``for`` and ``next`` take it.
PROTOCOL = frozenset({"StopIteration"})
# A problem line of a Spark job's sealed result file (<code>: <detail>): the job ends with its job's row of that code (result_file.job_row).
PROBLEM_LINE = re.compile(r"spark/[a-z_/]+\.py:[0-9]+: [a-z][a-z0-9_]*: ")
# A function whose returned text is advice that a command shows: a code has no space, a text of advice does.
CHECK_NAME = re.compile(r"problem|refusal|reason")
FIRST_PARTY = frozenset({"scripts", "replay", "orchestration", "spark", "casefile", "features", "tests"})
# The ways to end the process, by the module that holds them; the built-in names need no import.
EXIT_MODULES = {"sys": frozenset({"exit"}), "os": frozenset({"_exit"}), "builtins": frozenset({"SystemExit", "exit", "quit"})}
# The one status that a caller gives and code in scope passes on: ``argparse``'s own ``exit`` (``QuietParser``).
FORWARDED_STATUS = frozenset({("scripts/ingestion/closed.py", "status")})
Sources = Sequence[tuple[str, ast.Module]]


def sources() -> Iterator[tuple[str, ast.Module]]:
    for root in ROOTS:
        path = ROOT / root
        for file in sorted([path] if path.is_file() else path.rglob("*.py")):
            yield file.relative_to(ROOT).as_posix(), ast.parse(file.read_text())


def terminal(node: ast.AST) -> str:
    return node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else ""


def parameter_calls(tree: ast.Module) -> set[int]:
    """The ids of the calls of a function's own parameter, as a ``show`` that a caller passes to print a prompt: no row of the boundary."""
    found: set[int] = set()
    for function in ast.walk(tree):
        if isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            names = {argument.arg for argument in (*function.args.posonlyargs, *function.args.args, *function.args.kwonlyargs)}
            found.update(id(node) for node in ast.walk(function) if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in names)
    return found


def prefix(node: ast.AST) -> str | None:
    """The fixed start of a family of rows that an f-string names with one value at its end: ``f"raw_copy_refused_{code}"`` gives ``raw_copy_refused_``."""
    if (
        isinstance(node, ast.JoinedStr)
        and len(node.values) == 2
        and isinstance(node.values[0], ast.Constant)
        and isinstance(node.values[1], ast.FormattedValue)
    ):
        return str(node.values[0].value)
    return None


def names_bound(node: ast.stmt) -> set[str]:
    """The names that a statement of a module's body binds: its constants, functions, classes and imports."""
    if isinstance(node, ast.Assign | ast.AnnAssign):
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        return {target.id for target in targets if isinstance(target, ast.Name)}
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return {node.name}
    if isinstance(node, ast.Import | ast.ImportFrom):
        return {(alias.asname or alias.name).split(".")[0] for alias in node.names}
    return set()


def int_constants(tree: ast.Module) -> dict[str, object]:
    """The module's own names bound once to a constant: a status or a job's name."""
    found: dict[str, object] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) and isinstance(node.value, ast.Constant):
            found[node.targets[0].id] = node.value.value
    return found


def class_bases() -> dict[str, set[str]]:
    """The base class names of each class that code in scope defines, by the last part of each base's name."""
    bases: dict[str, set[str]] = {}
    for _, tree in sources():
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef):
                bases.setdefault(node.name, set()).update(terminal(base) for base in node.bases)
    return bases


def mapped(name: str, bases: dict[str, set[str]], seen: frozenset[str] = frozenset()) -> bool:
    """Whether the class ``name`` or a base class of it has a row in ``results.RAISED``, or is a class of Python that the boundary maps by its MRO."""
    if name in results.RAISED:
        return True
    if name in seen:
        return False
    known = getattr(builtins, name, None)
    if isinstance(known, type) and issubclass(known, BaseException):
        return any(kind.__name__ in results.RAISED for kind in known.__mro__)
    return any(mapped(base, bases, seen | {name}) for base in bases.get(name, ()))


def row_text(node: ast.AST, constants: dict[str, object]) -> str | None:
    """The code that a ``show`` argument names: a text, or an f-string of the module's own constant names and text (``f"{JOB}_timeout"``). None when a part
    is not known here, as for a job's name that a caller passes."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        parts = []
        for value in node.values:
            if isinstance(value, ast.Constant):
                parts.append(str(value.value))
            elif isinstance(value, ast.FormattedValue) and isinstance(value.value, ast.Name) and isinstance(constants.get(value.value.id), str | int):
                parts.append(str(constants[value.value.id]))
            else:
                return None
        return "".join(parts)
    return None


def family(node: ast.AST) -> str | None:
    """The suffix of a family of job rows that an f-string names with a job that a caller passes: ``f"{job}_timeout"`` gives ``_timeout``."""
    if isinstance(node, ast.JoinedStr) and len(node.values) == 2 and isinstance(node.values[0], ast.FormattedValue):
        tail = node.values[1]
        if isinstance(tail, ast.Constant) and isinstance(tail.value, str) and tail.value.startswith("_"):
            return tail.value
    return None


# The names that hold the clause of a kept debugging copy (``terraform_wrapper.kept_note``) at the end of an advice.
KEPT_NAMES = frozenset({"kept", "note"})


def built_texts(selected: Sources) -> list[tuple[str, str]]:
    """The text of every ``raise`` whose message is fixed advice, as the module gives it: a text, a module constant that names one, or an f-string made only of
    its module's own names (and the clause of a kept copy, which is not advice): the place and the text. A text without a space is a code, not advice. A
    module that needs a package that is not installed where the fast tests run (Dagster, VitalDB) is read as far as its imports allow: not at all."""
    found = []
    for relative, tree in selected:
        module_names = {name for node in tree.body for name in names_bound(node)}
        namespace: dict[str, object] | None = None
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call) and node.exc.args):
                continue
            text = node.exc.args[0]
            if isinstance(text, ast.Constant) and isinstance(text.value, str):
                if " " in text.value:
                    found.append((f"{relative}:{node.lineno}", text.value))
                continue
            if isinstance(text, ast.Name) and text.id in module_names:
                text = ast.fix_missing_locations(ast.copy_location(ast.JoinedStr([ast.FormattedValue(text, -1)]), text))
            if not isinstance(text, ast.JoinedStr):
                continue
            *head, last = text.values
            stripped = (
                isinstance(last, ast.FormattedValue) and getattr(last.value, "id", "") in KEPT_NAMES and bool(head) and isinstance(head[-1], ast.Constant)
            )
            if stripped and isinstance(head[-1], ast.Constant):
                # The clause of a kept debugging copy (``held_output.KEPT_CLAUSE``) is not part of the advice.
                text = ast.fix_missing_locations(ast.copy_location(ast.JoinedStr([*head[:-1], ast.Constant(str(head[-1].value).removesuffix("; "))]), text))
            used = {name.id for part in text.values if isinstance(part, ast.FormattedValue) for name in ast.walk(part.value) if isinstance(name, ast.Name)}
            if (not used and not stripped) or not used <= module_names | set(dir(builtins)):
                continue
            if namespace is None:
                try:
                    namespace = vars(importlib.import_module(relative.removesuffix(".py").replace("/", ".")))
                except ModuleNotFoundError as error:
                    if (error.name or "").split(".")[0] in FIRST_PARTY:
                        raise
                    break
            value = str(eval(compile(ast.Expression(text), relative, "eval"), dict(namespace)))  # noqa: S307
            if " " in value:
                found.append((f"{relative}:{node.lineno}", value))
    return found


def notice_texts(selected: Sources) -> set[str]:
    """The text of every notice that code in scope makes of a code and a named subject alone (``Notice(Code.X, subject=Subject.Y)``)."""
    found = set()
    for _, tree in selected:
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and terminal(node.func) == "Notice" and node.args and isinstance(node.args[0], ast.Attribute)):
                continue
            keywords = {keyword.arg: keyword.value for keyword in node.keywords}
            subject = keywords.get("subject")
            if set(keywords) <= {"subject"} and terminal(node.args[0].value) == "Code":
                if subject is None:
                    found.add(render(Notice(Code[node.args[0].attr])))
                elif isinstance(subject, ast.Attribute) and terminal(subject.value) == "Subject":
                    found.add(render(Notice(Code[node.args[0].attr], subject=Subject[subject.attr])))
    return found


def listed_refusals(selected: Sources) -> list[tuple[str, str]]:
    """Every text of a module's closed list of refusals (its constant ``REFUSALS``, which holds texts), as the module builds it."""
    found: list[tuple[str, str]] = []
    for relative, tree in selected:
        names = [target.id for node in tree.body if isinstance(node, ast.Assign) for target in node.targets if isinstance(target, ast.Name)]
        for name in (name for name in names if name == "REFUSALS"):
            try:
                value = getattr(importlib.import_module(relative.removesuffix(".py").replace("/", ".")), name)
            except ModuleNotFoundError as error:
                if (error.name or "").split(".")[0] in FIRST_PARTY:
                    raise
                continue
            texts = value.values() if isinstance(value, dict) else value
            found.extend((f"{relative}: {name}", text) for text in texts if isinstance(text, str) and " " in text)
    return found


# The sealed jobs whose problems are ``<code>: failed`` (``result_file.job_row``), each with the modules that hold its closed list of codes (``CODES``) or that
# flag its codes (``flag("<code>")``). Every module of ``spark`` that defines ``CODES`` is one of them.
SEALED_CODES = {
    "patient_split": ("spark/split_table.py",),
    "silver_signals": ("spark/silver/checks.py",),
    "silver_hypotension": ("spark/silver/hypotension_checks.py",),
    "silver_cases": ("spark/silver_cases.py", "spark/silver_cases_run.py"),
}
# A job whose codes have an exit status of their own (``EXIT_CODES``): its row of each code has that status.
STATUS_CODES = {"bronze_clinical_lab": "spark.bronze_clinical_lab_cli"}


def sealed_codes(paths: tuple[str, ...]) -> set[str]:
    """The codes that the modules list in ``CODES`` or ``JOB_CODES`` or pass to ``flag``, as a literal or as the first item of a tuple that a comprehension of
    ``flag`` reads."""
    codes: set[str] = set()
    for path in paths:
        tree = ast.parse((ROOT / path).read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and any(terminal(target) in {"CODES", "JOB_CODES"} for target in node.targets):
                codes.update(item.value for item in ast.walk(node.value) if isinstance(item, ast.Constant) and isinstance(item.value, str))
            if isinstance(node, ast.Call) and terminal(node.func) == "flag" and node.args and isinstance(node.args[0], ast.Constant):
                codes.add(str(node.args[0].value))
            if isinstance(node, ast.ListComp) and isinstance(node.elt, ast.Call) and terminal(node.elt.func) == "flag":
                for generator in node.generators:
                    for item in generator.iter.elts if isinstance(generator.iter, ast.Tuple) else ():
                        if isinstance(item, ast.Tuple) and isinstance(item.elts[0], ast.Constant):
                            codes.add(str(item.elts[0].value))
    return codes


def imported_files(relative: str, tree: ast.Module) -> set[str]:
    """The files of this repository that the module imports, with the packages on the way to each."""
    parts = relative.removesuffix(".py").split("/")
    found: set[str] = set()
    for node in ast.walk(tree):
        names: list[str] = []
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = ".".join([*parts[: -node.level], *([node.module] if node.module else [])]) if node.level else node.module or ""
            names = [base, *(f"{base}.{alias.name}" for alias in node.names)]
        for name in names:
            bits = name.split(".")
            for end in range(1, len(bits) + 1):
                stem = "/".join(bits[:end])
                found.update(file for file in (f"{stem}.py", f"{stem}/__init__.py") if (ROOT / file).is_file())
    return found - {"scripts/results.py"}


def replay_sources() -> list[tuple[str, ast.Module]]:
    """The replay service and every module of this repository that it imports, at any depth."""
    found: dict[str, ast.Module] = {}
    todo = [path.relative_to(ROOT).as_posix() for path in sorted((ROOT / "replay" / "service").rglob("*.py"))]
    while todo:
        relative = todo.pop()
        if relative not in found:
            found[relative] = ast.parse((ROOT / relative).read_text())
            todo.extend(imported_files(relative, found[relative]))
    return sorted(found.items())


def constants_in_reach(tree: ast.Module) -> dict[str, object]:
    """The module's own constants and those that it imports by name from a module of this repository."""
    found: dict[str, object] = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module and (path := ROOT / f"{node.module.replace('.', '/')}.py").is_file():
            theirs = int_constants(ast.parse(path.read_text()))
            found.update({alias.asname or alias.name: theirs[alias.name] for alias in node.names if alias.name in theirs})
    return found | int_constants(tree)


def exit_names(tree: ast.Module) -> tuple[set[str], dict[str, str]]:
    """The names under which the module can end the process: the plain names, and the names of the modules that hold an exit."""
    plain = set(EXIT_MODULES["builtins"])
    modules: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update({alias.asname or alias.name: alias.name for alias in node.names if alias.name in EXIT_MODULES})
        elif isinstance(node, ast.ImportFrom) and node.module in EXIT_MODULES:
            plain.update(alias.asname or alias.name for alias in node.names if alias.name in EXIT_MODULES[node.module])
    return plain, modules


def is_status_value(value: ast.AST | None, statuses: set[int]) -> bool:
    """Whether a returned value is None, a status that a row has, or the value of a call (typed by the function's own return type), and, in a conditional
    expression or a boolean test, every part is one: a text in any branch is no status."""
    if value is None:
        return True
    if isinstance(value, ast.Constant):
        found = value.value
        return found is None or (isinstance(found, int) and not isinstance(found, bool) and found in statuses)
    if isinstance(value, ast.IfExp):
        return is_status_value(value.body, statuses) and is_status_value(value.orelse, statuses)
    if isinstance(value, ast.BoolOp):
        return all(is_status_value(part, statuses) for part in value.values)
    return not isinstance(value, ast.JoinedStr | ast.List | ast.Tuple | ast.Dict | ast.Set | ast.BinOp)


def main_gives_status(tree: ast.Module, statuses: set[int]) -> bool:
    """Whether the one ``main`` that the module defines is typed to return a status (``int``, ``int | None`` or ``None``) and returns, where it returns a
    constant, only None or a status that a row has, in every branch of a conditional expression too. A ``main`` that the module does not define cannot be
    read, so it is not provably a status."""
    functions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main"]
    if len(functions) != 1 or functions[0].returns is None or ast.unparse(functions[0].returns) not in {"int", "int | None", "None"}:
        return False
    return all(is_status_value(node.value, statuses) for node in ast.walk(functions[0]) if isinstance(node, ast.Return))


def exit_problems(selected: Sources) -> list[str]:
    """Each call that ends the process with something that is not provably a status of a row, and each other use of an exit.

    A status is provably one when it is absent, a number or a constant that a row has, or what the module's own typed ``main`` returns
    (``main_gives_status``). A parameter whose default is an exit is that exit under the parameter's name, and its calls are held to the same rule.
    ``except SystemExit`` only takes one.
    """
    statuses = {row.status for row in results.ROWS}
    wrong: list[str] = []
    forwarded: set[tuple[str, str]] = set()
    for relative, tree in selected:
        constants = constants_in_reach(tree)
        plain, modules = exit_names(tree)

        def ends(node: ast.AST, plain: set[str] = plain, modules: dict[str, str] = modules) -> bool:
            if isinstance(node, ast.Name):
                return isinstance(node.ctx, ast.Load) and node.id in plain
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id in modules:
                return node.attr in EXIT_MODULES[modules[node.value.id]]
            return False

        allowed: set[int] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                allowed.add(id(node.func))
            elif isinstance(node, ast.ExceptHandler) and node.type is not None:
                allowed.update(id(part) for part in ast.walk(node.type))
            elif isinstance(node, ast.arguments):
                positional = [*node.posonlyargs, *node.args]
                paired = [*zip(positional[len(positional) - len(node.defaults) :], node.defaults, strict=True)]
                paired += [(parameter, default) for parameter, default in zip(node.kwonlyargs, node.kw_defaults, strict=True) if default is not None]
                for parameter, default in paired:
                    if ends(default):
                        allowed.add(id(default))
                        plain.add(parameter.arg)
        for node in ast.walk(tree):
            if ends(node) and id(node) not in allowed:
                wrong.append(f"{relative}:{getattr(node, 'lineno', 0)}: an exit that is not called")
            if not (isinstance(node, ast.Call) and ends(node.func)):
                continue
            if node.keywords or len(node.args) > 1:
                wrong.append(f"{relative}:{node.lineno}: {ast.unparse(node)}")
                continue
            argument = node.args[0] if node.args else ast.Constant(0)
            value = constants.get(argument.id) if isinstance(argument, ast.Name) else argument.value if isinstance(argument, ast.Constant) else None
            if isinstance(value, int) and not isinstance(value, bool) and value in statuses:
                continue
            if (
                isinstance(argument, ast.Call)
                and isinstance(argument.func, ast.Attribute)
                and argument.func.attr == "main"
                and isinstance(argument.func.value, ast.Name)
            ):
                continue
            if isinstance(argument, ast.Call) and isinstance(argument.func, ast.Name) and argument.func.id == "main" and main_gives_status(tree, statuses):
                continue
            if isinstance(argument, ast.Name) and (relative, argument.id) in FORWARDED_STATUS:
                forwarded.add((relative, argument.id))
                continue
            wrong.append(f"{relative}:{node.lineno}: {ast.unparse(argument)}")
    read = {relative for relative, _ in selected}
    wrong.extend(f"{relative}: no exit passes on {name} any more" for relative, name in sorted(FORWARDED_STATUS - forwarded) if relative in read)
    return wrong


def named_by(selected: Sources) -> Callable[[results.Result], bool]:
    """Whether the code of ``selected`` names a row: by its code, its advice, a job family, a notice, a refusal or a class that it maps to."""
    texts: set[str] = set()
    suffixes: set[str] = set()
    members: set[str] = set()
    named: set[str] = set()
    prefixes: set[str] = set()
    job_codes = False  # a job's row of its own code: ``f"{job}_{first}"``
    for _, tree in selected:
        constants = int_constants(tree)
        compared = {id(part) for node in ast.walk(tree) if isinstance(node, ast.Compare) for item in (node.left, *node.comparators) for part in ast.walk(item)}
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) in compared:
                continue
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                texts.update({node.value, node.value.rstrip("\n")})
                # A problem text starts with its code, which names the job's row (``result_file.problem_code``).
                if begun := re.match(r"([a-z][a-z0-9_]*): ", node.value):
                    texts.add(begun.group(1))
            elif isinstance(node, ast.JoinedStr):
                whole = row_text(node, constants)
                if whole is not None:
                    texts.add(whole)
                suffix = family(node)
                if suffix is not None:
                    suffixes.add(suffix)
                start = prefix(node)
                if start is not None:
                    prefixes.add(start)
                middle = node.values[1] if [type(part) for part in node.values] == [ast.FormattedValue, ast.Constant, ast.FormattedValue] else None
                if isinstance(middle, ast.Constant) and middle.value == "_":
                    job_codes = True
                texts.add("".join(str(part.value) for part in node.values if isinstance(part, ast.Constant)))
            elif isinstance(node, ast.Attribute) and terminal(node.value) in ("Code", "Refusal"):
                members.add(f"{terminal(node.value)}.{node.attr}")
            elif isinstance(node, ast.Name | ast.ClassDef):
                named.add(node.id if isinstance(node, ast.Name) else node.name)
            if isinstance(node, ast.Attribute):
                named.add(node.attr)  # a class named by its module: ``subprocess.CalledProcessError``
    texts.update(value for _, value in built_texts(selected))
    texts.update(notice_texts(selected))
    texts.update(text for _, text in listed_refusals(selected))
    by_class = {code for name, code in results.RAISED.items() if name in named or hasattr(builtins, name)}
    always = set(results.BY_STATUS.values()) | {results.UNEXPECTED, results.UNLISTED, results.INVALID} | by_class

    def used(row: results.Result) -> bool:
        notice = next((member for member in Code if f"notice_{member.name.lower()}" == row.code), None)
        refusal = next((member for member in Refusal if member.value == row.code), None)
        job = next((job for job in JOB_WORKLOADS if row.code.startswith(f"{job}_")), None)
        return (
            row.code in always
            or row.code in texts
            or row.advice in texts
            or (job is not None and row.code.removeprefix(job) in suffixes)
            or (job is not None and job_codes and row.code.removeprefix(f"{job}_") in texts)
            or any(row.code.startswith(start) and row.code.removeprefix(start) in texts for start in prefixes if start)
            or (notice is not None and f"Code.{notice.name}" in members)
            or (refusal is not None and f"Refusal.{refusal.name}" in members)
        )

    return used


# A guard in the command of a tracked Compose service writes one fixed line to standard error and exits with its status (``echo <words> >&2; exit <N>``).
# Whether the shell really exits there depends on everything around the line (a subshell, a pipe, a comment, a function, a substitution), and six rounds of
# a static parser each missed another construct (tool-reply module, part A). So a guard is run, not parsed (owner decision A after the 6th rejection): each
# case of ``GUARD_RUNS`` runs a service's command script under the shell that its command names, with an input that trips one guard, and gives the line
# that the run wrote last on standard error and its exit status. The parser below only finds the lines that the scripts hold (``written_lines``), so that
# every held line is written by a run, occurrence for occurrence.
REDIRECT = ">&"
GUARD_SECONDS = 10
# A path of a script that a case gives a file or a folder of its own: None for a file that is absent, a text for a file with that text, FOLDER for a folder.
FOLDER = object()


class GuardRun:
    """One run of a service's command script: the Compose file and service, the variables it is given and the paths of the script it is given instead."""

    def __init__(self, file: str, service: str, variables: dict[str, str], paths: dict[str, object]) -> None:
        self.file, self.service, self.variables, self.paths = file, service, variables, paths


NESSIE_MOUNTED_FILE = "/run/secrets/nessie_database_password"
NESSIE_CONFIG = "/run/nessie_config"
# The two secret files of OpenBao's entrypoint script (``compose/openbao/start.sh``, a config of the service that its entrypoint runs; tool-reply part B).
OPENBAO_KEY_FILE = "/run/secrets/openbao_unlock_key_file"
OPENBAO_BOOTSTRAP_FILE = "/run/secrets/openbao_bootstrap_secret_id"
GUARD_RUNS = (
    GuardRun("caddy.yml", "caddy", {"TS_ADDRESS": ""}, {}),
    GuardRun("caddy.yml", "caddy", {"TS_ADDRESS": "10.0.0.300x"}, {}),
    GuardRun("caddy.yml", "caddy", {"TS_ADDRESS": "100.64.0.1", "TS_HOST_NAME": "Not_A_Host"}, {}),
    GuardRun("nessie.yml", "nessie", {}, {NESSIE_MOUNTED_FILE: None, NESSIE_CONFIG: FOLDER}),
    GuardRun("nessie.yml", "nessie", {}, {NESSIE_MOUNTED_FILE: "", NESSIE_CONFIG: FOLDER}),
    GuardRun("openbao.yml", "openbao", {}, {OPENBAO_KEY_FILE: "SOME_OTHER_KEY=synthetic\n", OPENBAO_BOOTSTRAP_FILE: "synthetic\n"}),
    GuardRun("openbao.yml", "openbao", {}, {OPENBAO_KEY_FILE: "OPENBAO_UNLOCK_KEY=synthetic\n", OPENBAO_BOOTSTRAP_FILE: None}),
)


def shell_words(line: str) -> list[str] | None:
    """The words and operators of one line of shell text, as ``shlex`` splits them, or None when the line cannot be split (a quote that is not closed)."""
    lexer = shlex.shlex(line, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        return list(lexer)
    except ValueError:
        return None


def scripts_of(text: str) -> list[str]:
    """The scripts of a Compose file: each string of its YAML document (a command given as one quoted string of a list, or a block). A file that is no YAML
    is one script, the text that it is."""
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError:
        return [text]
    strings: list[str] = []
    waiting = [document]
    while waiting:
        item = waiting.pop()
        if isinstance(item, str):
            strings.append(item)
        elif isinstance(item, dict):
            waiting.extend([*item.keys(), *item.values()])
        elif isinstance(item, list):
            waiting.extend(item)
    return strings


def standard_error_echoes(lines: Sequence[str]) -> tuple[list[str], list[str]]:
    """The line of each ``echo`` to standard error of ``lines`` (``>&2`` after the words of the nearest ``echo``, joined by one space as ``echo`` joins
    them; a word with a ``$`` is no fixed line), and the lines that write to standard error and cannot be read: a line that cannot be split, or one with
    ``>&`` inside a quoted word (a nested ``sh -c``)."""
    found: list[str] = []
    unreadable: list[str] = []
    for text in lines:
        words = shell_words(text)
        if words is None:
            if REDIRECT in text:
                unreadable.append(text)
            continue
        if any(REDIRECT in word and not all(character in "();<>|&" for character in word) for word in words):
            unreadable.append(text)
        for at, word in enumerate(words):
            if word != REDIRECT or words[at + 1 : at + 2] != ["2"]:
                continue
            start = max((index for index in range(at) if words[index] == "echo"), default=None)
            arguments = [] if start is None else words[start + 1 : at]
            if arguments and not any("$" in argument for argument in arguments):
                found.append(" ".join(arguments))
    return found, unreadable


def written_lines(text: str) -> list[str]:
    """The line of each ``echo ... >&2`` of the shell ``text``, in any quoting and any number of words."""
    return standard_error_echoes(text.splitlines())[0]


# Any write to standard error that the guard reader does not read as an ``echo <fixed words> >&2`` (``>&2 echo``, ``printf ... >&2``, ``1>&2``, a line that
# goes on to the next one, ``/dev/stderr``, ``/dev/fd/2``, a word with ``$``) fails closed: in a service with guard runs it is an unreadable line, and in any
# other script it is a script that writes to standard error with no guard runs (round 7 review).
WRITES_STANDARD_ERROR = re.compile(r">\s*&\s*2(?![0-9])|/dev/stderr|/dev/fd/2(?![0-9])")
# The programs that the guard scripts call; a run's PATH holds these alone, so no other program of the machine (a ``caddy`` after a guard that did not
# exit) can start.
GUARD_PROGRAMS = ("grep", "cat", "sed", "head")


def service_document(path: Path) -> object:
    """The YAML document of a service file, or None when the file is no YAML (a file that cannot be read is no script, so its guards are no guards)."""
    try:
        return yaml.safe_load(path.read_text())
    except yaml.YAMLError:
        return None


def command_script(document: object, service: str) -> tuple[str, str] | None:
    """The shell and script of a service's command (``[sh or bash, -c, script]``), or None when the command is no such script. Any missing or empty
    level of the YAML document is no script."""
    services = document.get("services") if isinstance(document, dict) else None
    definition = services.get(service) if isinstance(services, dict) else None
    command = definition.get("command") if isinstance(definition, dict) else None
    if isinstance(command, list) and len(command) == 3 and command[0] in ("sh", "bash") and command[1] == "-c" and isinstance(command[2], str):
        return command[0], command[2]
    return None


def entrypoint_script(document: object, service: str, folder: Path) -> tuple[str, str, Path] | str | None:
    """The shell, script and path of a service whose entrypoint runs a shell script that the service mounts as a Compose config
    (``[/bin/sh, /openbao/start.sh]`` with a config of that target and its ``file``): the script is a file of the repository, read from ``folder`` (the
    services' folder) by the config's path. None when the entrypoint is no such script; a problem when the config or its file is missing."""
    services = document.get("services") if isinstance(document, dict) else None
    definition = services.get(service) if isinstance(services, dict) else None
    entrypoint = definition.get("entrypoint") if isinstance(definition, dict) else None
    if not (isinstance(entrypoint, list) and len(entrypoint) == 2 and entrypoint[0] in ("/bin/sh", "/bin/bash") and isinstance(entrypoint[1], str)):
        return None
    configs = definition.get("configs") if isinstance(definition, dict) else None
    sources = [item.get("source") for item in configs or () if isinstance(item, dict) and item.get("target") == entrypoint[1]]
    declared = document.get("configs") if isinstance(document, dict) else None
    entry = declared.get(sources[0]) if len(sources) == 1 and isinstance(declared, dict) else None
    file = entry.get("file") if isinstance(entry, dict) else None
    if not isinstance(file, str):
        return f"the entrypoint script of {service} is no config of the service with a file"
    path = (folder / file).resolve()
    if not path.is_file():
        return f"the entrypoint script of {service} is not in this checkout"
    return Path(entrypoint[0]).name, path.read_text(), path


def service_script(root: Path, file: str, service: str) -> tuple[str, str, Path | None] | str | None:
    """The shell and script that a service's guard runs run, and the path of the script when it is a file of its own (an entrypoint script): its command
    (``command_script``, as the service file writes it, ``$$`` for ``$``) or its entrypoint script (``entrypoint_script``, as its file writes it).
    None when the service file is not under ``root``; a problem when neither is a script that the guard runs can run."""
    path = root / "compose" / "services" / file
    if not path.is_file():
        return None
    document = service_document(path)
    found = command_script(document, service)
    if found is not None:
        return found[0], found[1], None
    script = entrypoint_script(document, service, path.parent)
    if script is None:
        return f"the command of {service} is not a shell script that the guard runs can run"
    return script


def guarded_services() -> list[tuple[str, str]]:
    """The (file, service) pairs that ``GUARD_RUNS`` runs, each once, in their order."""
    return list(dict.fromkeys((case.file, case.service) for case in GUARD_RUNS))


def held_guard_lines(root: Path) -> tuple[dict[tuple[str, str], Counter[str]], list[str]]:
    """For each service with guard runs, the guard lines that its command script holds, one count for each occurrence; and the problems of the scripts:
    a line of such a script that writes to standard error and is no guard line that the reader reads, and any other script of a service file that writes
    to standard error."""
    held: dict[tuple[str, str], Counter[str]] = {}
    problems: list[str] = []
    covered: dict[str, set[str]] = {}
    covered_files: set[Path] = set()
    for file, service in guarded_services():
        found = service_script(root, file, service)
        if found is None:
            continue
        if isinstance(found, str):
            problems.append(found)
            continue
        _, script, own_file = found
        if own_file is None:
            covered.setdefault(file, set()).add(script)
        else:
            covered_files.add(own_file)
        lines, unreadable = standard_error_echoes(script.splitlines())
        # A line is read only when each of its writes to standard error is one of its echo lines: one unread write beside a read one is unread.
        unread = [line for line in script.splitlines() if len(WRITES_STANDARD_ERROR.findall(line)) > len(standard_error_echoes([line])[0])]
        if unreadable or unread:
            problems.append(f"a line of {service}'s script writes to standard error and is no guard line that the reader reads")
        held[(file, service)] = Counter(lines)
    for path in sorted((root / "compose" / "services").glob("*.yml")):
        for script in scripts_of(path.read_text()):
            if script not in covered.get(path.name, set()) and WRITES_STANDARD_ERROR.search(script):
                problems.append(f"a script of {path.name} writes to standard error and has no guard runs")
    # A shell script of its own under compose (an entrypoint script) that writes to standard error is covered only by the runs of the service that runs it.
    for path in sorted((root / "compose").rglob("*.sh")):
        if path.resolve() not in covered_files and WRITES_STANDARD_ERROR.search(path.read_text()):
            problems.append(f"the script {path.relative_to(root).as_posix()} writes to standard error and has no guard runs")
    return held, problems


def run_guard(root: Path, case: GuardRun) -> tuple[str, int] | str | None:
    """The line that the case's run wrote last on standard error and its exit status; None when the case's file is not under ``root``; a problem when the
    command is not ``<sh or bash> -c <script>``, the run passed its deadline, or it wrote on standard output. The run's PATH is a folder that holds only
    ``GUARD_PROGRAMS``."""
    found = service_script(root, case.file, case.service)
    if found is None or isinstance(found, str):
        return found
    shell, text, own_file = found
    with tempfile.TemporaryDirectory(prefix="guard_run_") as folder:
        programs = Path(folder) / "programs"
        programs.mkdir()
        for program in GUARD_PROGRAMS:
            located = shutil.which(program, path="/usr/bin:/bin")
            if located is None:
                return f"the guard runs need {program}, which this machine does not have"
            (programs / program).symlink_to(located)
        # Compose writes ``$`` as ``$$`` in a command; a script of its own is run as written.
        script = text.replace("$$", "$") if own_file is None else text
        for index, (original, given) in enumerate(case.paths.items()):
            target = Path(folder) / f"path_{index}"
            if given is FOLDER:
                target.mkdir()
            elif isinstance(given, str):
                target.write_text(given)
            script = script.replace(original, str(target))
        located_shell = shutil.which(shell, path="/usr/bin:/bin")
        if located_shell is None:
            return f"the guard runs need {shell}, which this machine does not have"
        try:
            ran = subprocess.run(  # noqa: S603
                [located_shell, "-c", script],
                cwd=folder,
                env={"PATH": str(programs), **case.variables},
                capture_output=True,
                timeout=GUARD_SECONDS,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return f"a guard run of {case.service} passed its deadline"
    if ran.stdout:
        return f"a guard run of {case.service} wrote on standard output"
    lines = ran.stderr.decode(errors="replace").splitlines()
    return (lines[-1] if lines else "", ran.returncode)


def guard_runs(root: Path | None = None) -> tuple[dict[tuple[str, str], list[tuple[str, int]]], list[str]]:
    """For each service with guard runs under ``root``, the line and exit status of each run, and the problems of the runs that gave none."""
    base = root or ROOT
    found: dict[tuple[str, str], list[tuple[str, int]]] = {}
    problems: list[str] = []
    for case in GUARD_RUNS:
        result = run_guard(base, case)
        if isinstance(result, tuple):
            found.setdefault((case.file, case.service), []).append(result)
        elif isinstance(result, str):
            problems.append(result)
    return found, problems


def compose_guard_lines(root: Path | None = None) -> list[tuple[str, int]]:
    """The line and exit status of each guard run of the tracked Compose services (``GUARD_RUNS``)."""
    return [run for runs in guard_runs(root)[0].values() for run in runs]


def guard_problems(root: Path | None = None) -> list[str]:
    """What is wrong with the guards of the Compose services under ``root``: a script that writes to standard error in a way that the reader does not read
    (``held_guard_lines``), a run that gave no line, a service whose held guard lines are not the lines that its own runs write (occurrence for
    occurrence), and a run whose line is no row's advice or whose exit status is not its row's."""
    base = root or ROOT
    held, problems = held_guard_lines(base)
    ran, failed = guard_runs(base)
    problems += failed
    for key in sorted(set(held) | set(ran)):
        if held.get(key, Counter()) != Counter(line for line, _ in ran.get(key, [])):
            problems.append(f"the guard lines that {key[1]} holds are not the lines that its runs write, occurrence for occurrence")
    for line, status in sorted(run for runs in ran.values() for run in runs):
        row = results.BY_ADVICE.get(line)
        if row is None or status != row.status or line != results.line(row.code).removesuffix("\n"):
            problems.append(f"the guard run that wrote {line!r} exited {status}, which is no row of that line and status")
    return problems


def guarded_rows(guards: Collection[tuple[str, int]]) -> set[str]:
    """The rows that the guards use: the row whose advice is a guard's line and whose status is the guard's exit status. A guard that exits with another
    status uses no row."""
    return {row.code for line, status in guards if (row := results.BY_ADVICE.get(line)) is not None and row.status == status}


def unused_rows() -> list[str]:
    """The rows that no code path uses. A replay's own row of a shared cause (``replay.service.serve.stopped_row``) is used only when the replay service or a
    module that it imports names the cause; the cause's own row is judged as every other row is. A row whose advice a Compose service's guard writes, with
    the row's status as its exit status (``guarded_rows``), is used."""
    variants = {f"replay_stopped_{code}": code for code in results.REPLAY_SHARED}
    in_scope = named_by(list(sources()))
    in_replay = named_by(replay_sources())
    guarded = guarded_rows(compose_guard_lines())
    unused = []
    for row in results.ROWS:
        cause = variants.get(row.code)
        if row.code in guarded:
            continue
        if not (in_scope(row) if cause is None else cause in results.TABLE and in_replay(results.TABLE[cause])):
            unused.append(row.code)
    return unused


class EveryEndingMapsToARow(unittest.TestCase):
    def test_every_raise_maps_to_a_row_by_its_class(self) -> None:
        bases = class_bases()
        unmapped = []
        for relative, tree in sources():
            for node in ast.walk(tree):
                if not isinstance(node, ast.Raise) or node.exc is None:
                    continue
                exc = node.exc
                while isinstance(exc, ast.Call) and terminal(exc.func) == "coded":
                    exc = exc.func.value if isinstance(exc.func, ast.Attribute) else exc
                target = exc.func if isinstance(exc, ast.Call) else exc
                name = terminal(target)
                if not name[:1].isupper() or name == "SystemExit" or name in PROTOCOL:
                    continue  # a caught error raised again keeps the row of its class; ``SystemExit`` is checked by its status
                if not mapped(name, bases):
                    unmapped.append(f"{relative}:{node.lineno}: {name}")
        self.assertEqual([], unmapped)

    def test_every_code_of_a_sealed_job_is_a_row_of_that_job_with_its_status(self) -> None:
        """A refusal shows its job's row of its first code (``result_file.job_row``): a code without one would show only the job's ``refused`` row."""
        listed = {path for paths in SEALED_CODES.values() for path in paths}
        defining = {
            relative
            for relative, tree in sources()
            if relative.startswith("spark/")
            and any(isinstance(node, ast.Assign) and any(terminal(target) == "CODES" for target in node.targets) for node in tree.body)
        }
        self.assertEqual([], sorted(defining - listed - {"spark/profile/checks.py", "spark/reconcile/checks.py", "spark/silver/label_checks.py"}))
        missing = [f"{job}_{code}" for job, paths in SEALED_CODES.items() for code in sorted(sealed_codes(paths)) if f"{job}_{code}" not in results.TABLE]
        self.assertEqual([], missing)
        for job, module in STATUS_CODES.items():
            for code, status in importlib.import_module(module).EXIT_CODES.items():
                with self.subTest(job=job, code=code):
                    self.assertEqual(status, results.TABLE[f"{job}_{code}"].status)

    def test_every_fixed_text_built_from_module_names_is_a_row(self) -> None:
        built = built_texts(list(sources()))
        wrong = [f"{where}: {value}" for where, value in built if value not in results.BY_ADVICE and not PROBLEM_LINE.match(f"{where}: {value}")]
        self.assertEqual([], wrong)

    def test_every_fixed_text_that_a_check_returns_is_a_row(self) -> None:
        """A check of a command (a function named for a problem, a refusal or a reason) returns advice that the command ends with (``show_advice``), as
        its value or as an entry of the problems that it collects by name."""
        wrong = []
        for relative, tree in sources():
            for function in ast.walk(tree):
                if not (isinstance(function, ast.FunctionDef) and CHECK_NAME.search(function.name)):
                    continue
                for node in ast.walk(function):
                    if not isinstance(node, ast.Return | ast.Assign):
                        continue
                    given = isinstance(node, ast.Return) or any(isinstance(target, ast.Subscript) for target in node.targets)
                    text = node.value.value if given and isinstance(node.value, ast.Constant) else None
                    if isinstance(text, str) and " " in text and text not in results.BY_ADVICE:
                        wrong.append(f"{relative}:{node.lineno}: {text}")
        self.assertEqual([], wrong)

    def test_every_text_of_a_closed_list_of_refusals_is_a_row(self) -> None:
        self.assertEqual([], [f"{where}: {text}" for where, text in listed_refusals(list(sources())) if text not in results.BY_ADVICE])

    def test_every_exit_status_is_the_status_of_a_row(self) -> None:
        self.assertEqual([], exit_problems(list(sources())))

    def test_the_exit_check_refuses_every_form_that_is_not_provably_a_status(self) -> None:
        plants = {
            "a local text": "def f():\n    detail = 'synthetic detail'\n    raise SystemExit(detail)\n",
            "a built text": "def f(detail):\n    raise SystemExit('synthetic ' + detail)\n",
            "a text of a call": "def f():\n    raise SystemExit(render())\n",
            "a status that no row has": "def f():\n    raise SystemExit(97)\n",
            "a truth value": "def f():\n    raise SystemExit(True)\n",
            "an exit imported under another name": "from sys import exit as finish\n\ndef f():\n    finish('synthetic detail')\n",
            "a module under another name": "import sys as system\n\ndef f():\n    system.exit('synthetic detail')\n",
            "an alias by assignment": "import sys\n\nfinish = sys.exit\n",
            "the built-in exit": "def f(detail):\n    exit(detail)\n",
            "the built-in quit": "def f():\n    quit('synthetic detail')\n",
            "a process exit of a value": "from os import _exit as leave\n\ndef f(value):\n    leave(value)\n",
            "an exit passed as a default": "import os\n\ndef f(stop=os._exit):\n    stop(97)\n",
            "an exit passed as a value": "import sys\n\ndef f(call):\n    call(sys.exit)\n",
            "a subclass of SystemExit": "class Stop(SystemExit):\n    pass\n",
            "a main that returns a text": "def main():\n    return 'synthetic detail'\n\nraise SystemExit(main())\n",
            "a main that returns a text beside a status": (
                "def main() -> int:\n    if cut():\n        return 'synthetic detail'\n    return 0\n\nraise SystemExit(main())\n"
            ),
            "a main that returns a status that no row has": "def main() -> int:\n    return 97\n\nraise SystemExit(main())\n",
            "a main with no return type": "def main():\n    return 0\n\nraise SystemExit(main())\n",
            "a main that returns text by its type": "def main() -> str:\n    return 'x'\n\nraise SystemExit(main())\n",
            "a main that the file does not define": "raise SystemExit(main())\n",
            "a main that returns a text through a conditional": "def main() -> int:\n    return 'detail' if cut() else 0\n\nraise SystemExit(main())\n",
            "a main that returns a text through a boolean": "def main() -> int:\n    return cut() or 'detail'\n\nraise SystemExit(main())\n",
            "a main of an object that a call made": "class Job:\n    def main(self) -> str:\n        return 'detail'\n\nraise SystemExit(Job().main())\n",
        }
        for name, source in plants.items():
            with self.subTest(name):
                self.assertTrue(exit_problems([("scripts/stack/synthetic_plant.py", ast.parse(source))]))

    def test_control_the_exit_check_takes_a_status_that_is_provably_one(self) -> None:
        source = (
            "import os\nimport sys\nfrom spark.session import DEADLINE_EXIT_CODE\nSTATUS = 2\n\n"
            "def f(job, stop=os._exit):\n    try:\n        raise SystemExit(STATUS)\n    except SystemExit:\n        stop(DEADLINE_EXIT_CODE)\n"
            "    sys.exit()\n    sys.exit(1)\n    sys.exit(job.main([]))\n    raise SystemExit(main())\n\n"
            "def main() -> int:\n    if STATUS:\n        return 1\n    return 0\n"
        )
        self.assertEqual([], exit_problems([("scripts/stack/synthetic_plant.py", ast.parse(source))]))

    def test_every_refusal_code_and_every_shown_or_kept_code_is_a_row(self) -> None:
        wrong = []
        for relative, tree in sources():
            constants = int_constants(tree)
            own = parameter_calls(tree)
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call) or id(node) in own:
                    continue
                name = terminal(node.func)
                if name == "coded":
                    for argument in node.args:
                        if isinstance(argument, ast.Attribute) and terminal(argument.value) == "Refusal" and Refusal[argument.attr].value not in results.TABLE:
                            wrong.append(f"{relative}:{node.lineno}: {argument.attr}")
                if name in SHOWING and node.args:
                    arguments = [node.args[0]]
                elif name == "keep_codes" and len(node.args) == 2 and isinstance(node.args[1], ast.List | ast.Tuple):
                    arguments = list(node.args[1].elts)
                else:
                    continue
                for argument in arguments:
                    suffix = family(argument)
                    code = row_text(argument, constants)
                    if suffix is not None and code is None:
                        missing = sorted(job for job in JOB_WORKLOADS if f"{job}{suffix}" not in results.TABLE)
                        if missing:
                            wrong.append(f"{relative}:{node.lineno}: {suffix} of {', '.join(missing)}")
                    elif code is not None and code not in results.TABLE:
                        wrong.append(f"{relative}:{node.lineno}: {code}")
        self.assertEqual([], wrong)


class EveryRowNamedAtRunTime(unittest.TestCase):
    """A row whose code a job builds from a value must be there for every value, or the job's ending raises instead of showing a row."""

    def test_every_code_of_a_table_maintenance_refusal_is_a_row(self) -> None:
        codes = {BOTH_CODE, *PROPERTY_CODES.values()}
        for name in ("spark/maintenance.py", "spark/jobs/table_maintenance.py"):
            for node in ast.walk(ast.parse((ROOT / name).read_text())):
                values: list[ast.expr] = []
                if isinstance(node, ast.Call):
                    values = [keyword.value for keyword in node.keywords if keyword.arg in ("code", "unreadable_code")]
                elif isinstance(node, ast.FunctionDef):
                    only = zip(node.args.kwonlyargs, node.args.kw_defaults, strict=True)
                    values = [value for argument, value in only if value is not None and "code" in argument.arg]
                    named = zip(reversed(node.args.args), reversed(node.args.defaults), strict=False)
                    values += [value for argument, value in named if "code" in argument.arg]
                codes |= {str(value.value) for value in values if isinstance(value, ast.Constant) and isinstance(value.value, str)}
        self.assertGreater(len(codes), 10)
        self.assertEqual([], sorted(code for code in codes if f"table_maintenance_{code}" not in results.TABLE))

    def test_every_code_of_the_split_table_read_is_a_row_of_each_job_that_reads_it(self) -> None:
        jobs = sorted(
            path.stem
            for path in (ROOT / "spark" / "jobs").glob("*.py")
            if path.stem in JOB_WORKLOADS and re.search(r"^from spark\.split_table import", path.read_text(), re.MULTILINE)
        )
        self.assertGreater(len(jobs), 4)
        self.assertEqual([], [f"{job}_{code}" for job in jobs for code in sorted(CODES_OF_THE_JOB) if f"{job}_{code}" not in results.TABLE])

    def test_every_refusal_of_the_launcher_is_a_row(self) -> None:
        codes = {refusal_of("record_load", None), refusal_of("no_such_job", "any"), refusal_of("record_load", "no_such_workload"), "usage"}
        self.assertEqual(4, len(codes))
        self.assertEqual([], sorted(str(code) for code in codes if f"spark_launcher_{code}" not in results.TABLE))


def copied_compose(folder: Path, change: Callable[[str, str], str] = lambda name, text: text) -> Path:
    """A copy, under ``folder``, of the files that the guard runs read: every service file of ``compose/services`` and every shell script under
    ``compose`` (an entrypoint script). ``change`` takes each file's path under ``compose`` and its text, and gives the text to write. Gives ``folder``."""
    sources = [*(ROOT / "compose" / "services").glob("*.yml"), *(ROOT / "compose").rglob("*.sh")]
    for source in sources:
        name = source.relative_to(ROOT / "compose").as_posix()
        target = folder / "compose" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(change(name, source.read_text()))
    return folder


class EveryRowIsUsed(unittest.TestCase):
    def test_no_row_of_the_table_is_left_without_a_code_path(self) -> None:
        self.assertEqual(set(), results.REPLAY_SHARED - set(results.TABLE))
        self.assertEqual([], unused_rows())

    def test_a_row_whose_advice_only_ends_in_a_text_that_code_names_is_unused(self) -> None:
        planted = results.Result("synthetic_unused_code", "synthetic unused advice: export_not_verified", 1)
        with mock.patch.object(results, "ROWS", (*results.ROWS, planted)):
            self.assertEqual([planted.code], unused_rows())

    def test_a_warning_row_that_no_code_path_names_is_unused(self) -> None:
        warning = results.Result("synthetic_probe_only_warning", "synthetic unproduced warning", 1)
        with (
            mock.patch.object(results, "ROWS", (*results.ROWS, warning)),
            mock.patch.object(results, "TABLE", results.TABLE | {warning.code: warning}),
            mock.patch.object(results, "WARNINGS", results.WARNINGS | {warning.code}),
        ):
            self.assertEqual([warning.code], unused_rows())

    def test_a_comparison_with_the_code_of_a_row_is_no_code_path_that_uses_it(self) -> None:
        warning = results.Result("synthetic_compared_warning", "synthetic compared warning", 1)
        reads_only = ast.parse("def compare(code: str) -> bool:\n    return code == 'synthetic_compared_warning' or code in ('synthetic compared warning',)\n")
        production = list(sources())
        with (
            mock.patch.object(results, "ROWS", (*results.ROWS, warning)),
            mock.patch.object(results, "TABLE", results.TABLE | {warning.code: warning}),
            mock.patch.object(results, "WARNINGS", results.WARNINGS | {warning.code}),
            mock.patch.object(sys.modules[__name__], "sources", return_value=iter([*production, ("scripts/stack/reader.py", reads_only)])),
        ):
            self.assertIn(warning.code, unused_rows())
        shown = ast.parse("def produce() -> int:\n    return show('synthetic_compared_warning')\n")
        with (
            mock.patch.object(results, "ROWS", (*results.ROWS, warning)),
            mock.patch.object(results, "TABLE", results.TABLE | {warning.code: warning}),
            mock.patch.object(results, "WARNINGS", results.WARNINGS | {warning.code}),
            mock.patch.object(sys.modules[__name__], "sources", return_value=iter([*production, ("scripts/stack/producer.py", shown)])),
        ):
            self.assertNotIn(warning.code, unused_rows())

    def test_a_replay_row_of_a_cause_that_the_replay_cannot_name_is_unused(self) -> None:
        cause = "export_not_verified"
        planted = results.Result(f"replay_stopped_{cause}", f"replay stopped: {results.TABLE[cause].advice}", 2)
        with (
            mock.patch.object(results, "ROWS", (*results.ROWS, planted)),
            mock.patch.object(results, "REPLAY_SHARED", results.REPLAY_SHARED | {cause}),
        ):
            self.assertEqual([planted.code], unused_rows())

    def test_a_guard_line_counts_only_with_the_exit_status_of_its_row(self) -> None:
        """The coverage read the line that a Compose service's guard writes and not its exit status, so changing a guard's ``exit 1`` to ``exit 2`` still
        counted its row as used (final review of the error table, L3). Each guard is read with its exit status, and a guard counts only for a row of that
        status."""
        real = compose_guard_lines()
        text = (ROOT / "compose" / "services" / "caddy.yml").read_text()
        self.assertIn("exit 1", text)
        with tempfile.TemporaryDirectory() as folder:
            copied_compose(Path(folder), lambda name, given: given.replace("exit 1", "exit 2", 1) if name == "services/caddy.yml" else given)
            with mock.patch.object(sys.modules[__name__], "ROOT", Path(folder)):
                planted = compose_guard_lines()
        self.assertNotEqual(real, planted)
        caddy = {"caddy_guard_address_not_tailscale", "caddy_guard_address_not_ipv4", "caddy_guard_host_name_form"}
        self.assertLessEqual(caddy, guarded_rows(real))
        self.assertEqual(guarded_rows(real) - {"caddy_guard_address_not_tailscale"}, guarded_rows(planted))

    def test_a_guard_counts_only_with_a_whole_exit_status(self) -> None:
        """``exit 1x`` was read as ``exit 1`` (delta recheck of the error table, N8): the status after a guard's line is a whole number, ended by the end of its
        command, so a guard whose status is not one counts for no row."""
        text = (ROOT / "compose" / "services" / "caddy.yml").read_text()
        caddy = {"caddy_guard_address_not_tailscale", "caddy_guard_address_not_ipv4", "caddy_guard_host_name_form"}
        for planted_status in ("1x", "10", "1_", "1.5"):
            with self.subTest(status=planted_status), tempfile.TemporaryDirectory() as folder:
                services = Path(folder) / "compose" / "services"
                services.mkdir(parents=True)
                (services / "caddy.yml").write_text(text.replace("exit 1", f"exit {planted_status}", 1))
                with mock.patch.object(sys.modules[__name__], "ROOT", Path(folder)):
                    planted = compose_guard_lines()
                self.assertEqual(caddy - {"caddy_guard_address_not_tailscale"}, guarded_rows(planted) & caddy)

    def test_every_guard_line_of_a_tracked_service_is_a_row_of_its_exit_status(self) -> None:
        """Nessie's two guard lines had no row of the table (delta recheck of the error table, N8): every guard of a tracked Compose service writes the advice
        of a row whose status is the guard's exit status, as Caddy's do, and each such line is read whole."""
        self.assertEqual([], guard_problems())
        self.assertTrue({"cannot read the database password file", "the database password file is empty"} <= {line for line, _ in compose_guard_lines()})

    def planted_guards(self, change: Callable[[str], str], service: str = "caddy.yml") -> list[str]:
        """The problems of the guards when ``change`` is applied to the text of one tracked service, in a copy of the services' folder and of the shell
        scripts under ``compose`` that a service runs as its entrypoint."""
        with tempfile.TemporaryDirectory() as folder:
            return guard_problems(copied_compose(Path(folder), lambda name, text: change(text) if name == f"services/{service}" else text))

    GUARD = 'echo "caddy: TS_ADDRESS is not an IPv4 address" >&2; exit 1'
    # The whole guard line ends with the group's ``; }``: a planted line is added after it, as a line of its own.
    WHOLE = GUARD + "; }"

    @staticmethod
    def then_adding(change: Callable[[str], str], extra: str) -> Callable[[str], str]:
        """The change that applies ``change`` and then adds ``extra`` at the end of the file."""
        return lambda text: change(text) + extra

    @staticmethod
    def swapping(old: str, new: str) -> Callable[[str], str]:
        """The change that replaces the first ``old`` of a text by ``new``."""
        return lambda text: text.replace(old, new, 1)

    def test_a_guard_counts_only_when_its_run_exits_with_its_row_s_status_and_writes_its_line(self) -> None:
        """Six rounds of a static shell parser each missed another construct that writes a guard's line and goes on (a subshell, a pipe before or after a
        compound command, a comment, a here-document, a command substitution over lines, backticks, a bash function block, a nested ``sh -c``): the parser
        credited a status that the shell never gave (tool-reply module, part A; owner decision A after the 6th rejection). The guards are run: each case runs
        a service's command script under the shell that the command names, with an input that trips one guard, and a row counts only when the run exits
        with the row's status, writes the row's line last on standard error and nothing on standard output; every guard line that the services hold must
        be written by a run, occurrence for occurrence."""
        advice = "caddy: TS_ADDRESS is not an IPv4 address"
        for label, text in (
            ("another status", f'echo "{advice}" >&2; exit 2'),
            ("a status that is not a whole number", f'echo "{advice}" >&2; exit 1x'),
            ("a second occurrence with the right status", f'echo "{advice}" >&2; exit 1'),
            ("a subshell", f'(echo "{advice}" >&2; exit 1)'),
            ("a group after a pipe", f'true | {{ echo "{advice}" >&2; exit 1; }}'),
            ("a group before a pipe", f'{{ echo "{advice}" >&2; exit 1; }} | true'),
            ("a loop after a pipe", f'echo x | while read y; do echo "{advice}" >&2; exit 1; done'),
            ("a background group", f'{{ echo "{advice}" >&2; exit 1; }} &'),
            ("a comment", f'true # echo "{advice}" >&2; exit 1'),
            ("a command substitution over lines", f'x="$$(\n          echo "{advice}" >&2; exit 1\n          )"'),
            ("backticks over lines", f'ignored=`\n          echo "{advice}" >&2; exit 1\n          `'),
            ("a function that is never called", f'check() {{\n          echo "{advice}" >&2; exit 1\n          }}'),
            ("a here-document", f'cat <<EOF\n          echo "{advice}" >&2; exit 1\n          EOF'),
            ("a nested shell", f"sh -c 'echo \"{advice}\" >&2; exit 2'"),
            ("a pipe then a comment before a case", f'true | # note\n          case x in\n            x) echo "{advice}" >&2; exit 1 ;;\n          esac'),
        ):
            with self.subTest(label):
                self.assertNotEqual([], self.planted_guards(self.swapping(self.WHOLE, self.WHOLE + "\n          " + text)))
        for label, change in (
            ("the guard's status changed", self.swapping(self.GUARD, self.GUARD.replace("exit 1", "exit 2"))),
            ("the guard made a subshell", self.swapping(self.WHOLE, self.WHOLE.replace("{ ", "( ").replace("; }", "; )"))),
            ("the guard's line changed", self.swapping(self.GUARD, self.GUARD.replace("IPv4", "IPv6"))),
            ("a run that also writes on standard output", self.swapping('case "$$TS_ADDRESS" in', 'echo note\n        case "$$TS_ADDRESS" in')),
        ):
            with self.subTest(label):
                self.assertNotEqual([], self.planted_guards(change))
        # A bash function block in Nessie's script (bash -c) is no guard either.
        nessie_guard = '[ -n "$$password" ] || { echo "the database password file is empty" >&2; exit 1; }'
        function = 'function check_empty {\n          echo "the database password file is empty" >&2; exit 1\n          }'
        self.assertNotEqual([], self.planted_guards(self.swapping(nessie_guard, function), service="nessie.yml"))
        # One service's other script says nothing of another service's guards.
        self.assertEqual([], self.planted_guards(lambda text: text + "\nx-other: |\n  { echo hi; } | cat\n"))
        # The real guards: seven runs, each the line and status of its row (OpenBao's entrypoint script's two since part B).
        self.assertEqual([], self.planted_guards(lambda text: text))
        self.assertEqual(
            sorted(
                [
                    ("caddy: TS_ADDRESS must be the host's Tailscale address", 1),
                    ("caddy: TS_ADDRESS is not an IPv4 address", 1),
                    ("caddy: TS_HOST_NAME is not a lower case host name", 1),
                    ("cannot read the database password file", 1),
                    ("the database password file is empty", 1),
                    ("the unlock key file holds no OPENBAO_UNLOCK_KEY line", 1),
                    ("the bootstrap secret ID file is missing or empty", 1),
                ]
            ),
            sorted(compose_guard_lines()),
        )

    def test_a_held_line_is_matched_only_by_its_own_service_s_runs_and_any_other_stderr_writer_fails_closed(self) -> None:
        """A dead ``echo`` of a guard's line, in a comment or in another file, was matched by a run of another writer of the same line (``>&2 echo``,
        ``printf``), as the held lines of every file were pooled and a writer that is no ``echo ... >&2`` was not read (tool-reply module, part A, round 7
        review). Each service's held lines are matched against its own runs, and any other write to standard error fails closed."""
        advice = "caddy: TS_ADDRESS is not an IPv4 address"
        for label, guard in (
            ("a redirection before the echo", f'{{ >&2 echo "{advice}"; exit 1; }}'),
            ("printf", f'{{ printf "%s\\n" "{advice}" >&2; exit 1; }}'),
            ("an echo whose words hold a variable", '{ echo "$$TS_ADDRESS" >&2; exit 1; }'),
            ("a line that goes on to the next", f'{{ echo "{advice}" \\\\\n          >&2; exit 1; }}'),
            ("standard error by its path", f'{{ echo "{advice}" > /dev/stderr; exit 1; }}'),
        ):
            with self.subTest(label):
                dead = f'\nx-dead: |\n  # echo "{advice}" >&2; exit 2\n'
                self.assertNotEqual([], self.planted_guards(self.then_adding(self.swapping("{ " + self.GUARD + "; }", guard), dead)))
        # A dead line in another service's file, beside a writer that is no echo, is no guard of Caddy's.
        printf = self.swapping("{ " + self.GUARD + "; }", f'{{ printf "%s\\n" "{advice}" >&2; exit 1; }}')
        dead_line = f'\nx-dead: |\n  echo "{advice}" >&2; exit 2\n'
        changes: dict[str, Callable[[str], str]] = {"services/caddy.yml": printf, "services/nessie.yml": lambda text: text + dead_line}
        with tempfile.TemporaryDirectory() as folder:
            self.assertNotEqual([], guard_problems(copied_compose(Path(folder), lambda name, text: changes[name](text) if name in changes else text)))
        # The runs see only the programs that the guards call: a script that would stop at any other program of the machine (here ``env``) goes on.
        self.assertEqual(
            [], self.planted_guards(self.swapping('case "$$TS_ADDRESS" in', 'if command -v env >/dev/null; then exit 9; fi\n        case "$$TS_ADDRESS" in'))
        )
        # An unread write on the same line as a guard that is read is still unread (round 8 review).
        tailscale = 'echo "caddy: TS_ADDRESS must be the host\'s Tailscale address" >&2; exit 1'
        for label, before in (
            ("printf in a branch", 'if false; then printf "%s\\n" "extra" >&2; fi; '),
            ("standard error by its path", 'echo "extra" > /dev/stderr; '),
            ("an echo whose words hold a variable", 'echo "$$TS_ADDRESS" >&2; '),
            ("a redirection before the echo", '>&2 echo "extra"; '),
        ):
            with self.subTest(label):
                self.assertNotEqual([], self.planted_guards(self.swapping(tailscale, before + tailscale)))
        # A script with no guard runs that writes to standard error in any form fails closed.
        self.assertNotEqual([], self.planted_guards(lambda text: text + '\nx-other: |\n  printf "note" >&2\n'))
        # A service file with an empty services key is a problem of its runs, and no error of the reader.
        self.assertNotEqual([], self.planted_guards(lambda text: "services:\n"))
        self.assertNotEqual([], self.planted_guards(lambda text: "services:\n  caddy:\n"))

    OPENBAO_LINES = ("the unlock key file holds no OPENBAO_UNLOCK_KEY line", "the bootstrap secret ID file is missing or empty")

    def planted_scripts(self, change: Callable[[str], str], script: str = "openbao/start.sh", extra: dict[str, str] | None = None) -> list[str]:
        """The problems of the guards when ``change`` is applied to the text of one shell script under ``compose`` (``script``, its path there), in a copy
        of the services' folder and of every shell script there, with ``extra`` files (path under ``compose`` to text) beside them."""
        with tempfile.TemporaryDirectory() as folder:
            compose = copied_compose(Path(folder), lambda name, text: change(text) if name == script else text) / "compose"
            for name, text in (extra or {}).items():
                (compose / name).parent.mkdir(parents=True, exist_ok=True)
                (compose / name).write_text(text)
            return guard_problems(Path(folder))

    def test_the_two_guards_of_the_openbao_entrypoint_script_are_run(self) -> None:
        """``compose/openbao/start.sh``, the entrypoint script of the OpenBao service (a Compose config outside ``compose/services``), holds two guards that
        the guard runs of part A did not cover (tool-reply module, part B, item 5; owner decision "Tool-reply part A after the 6th rejection: run the Compose
        guards"). Each has a run case: it exits with its row's status and writes its line, and the script holds each line once, as its runs write them."""
        runs, problems = guard_runs()
        self.assertEqual([], problems)
        self.assertEqual(sorted((line, 1) for line in self.OPENBAO_LINES), sorted(runs.get(("openbao.yml", "openbao"), [])))
        held, held_problems = held_guard_lines(ROOT)
        self.assertEqual([], held_problems)
        self.assertEqual(Counter(self.OPENBAO_LINES), held.get(("openbao.yml", "openbao")))
        self.assertEqual({"openbao_guard_unlock_key_line", "openbao_guard_bootstrap_secret_id"}, guarded_rows(runs[("openbao.yml", "openbao")]))
        self.assertEqual([], self.planted_scripts(lambda text: text))

    def test_a_guard_planted_in_an_entrypoint_script_is_judged_by_its_runs(self) -> None:
        guard = 'echo "the bootstrap secret ID file is missing or empty" >&2'
        for label, change in (
            (
                "a third guard with no run",
                lambda text: text.replace("export OPENBAO_UNLOCK_KEY", 'echo "the unlock key is cut" >&2\nexit 1\nexport OPENBAO_UNLOCK_KEY'),
            ),
            ("a guard's status changed", lambda text: text.replace("  exit 1\nfi\nexport", "  exit 2\nfi\nexport")),
            ("a guard's line changed", lambda text: text.replace(guard, guard.replace("missing", "absent"))),
            ("a guard that goes on", lambda text: text.replace("  exit 1\nfi\nexport", "  true\nfi\nexport")),
            (
                "a second occurrence of a guard's line",
                lambda text: text.replace("export OPENBAO_UNLOCK_KEY", f"true || {{ {guard}; exit 1; }}\nexport OPENBAO_UNLOCK_KEY"),
            ),
            (
                "a write to standard error that is no guard",
                lambda text: text.replace("export OPENBAO_UNLOCK_KEY", 'printf "note" >&2\nexport OPENBAO_UNLOCK_KEY'),
            ),
        ):
            with self.subTest(label):
                self.assertNotEqual([], self.planted_scripts(change))
        # A shell script under compose that no service runs as its entrypoint and that writes to standard error has no guard runs: it fails closed.
        self.assertNotEqual([], self.planted_scripts(lambda text: text, extra={"other/start.sh": '#!/bin/sh\necho "a guard" >&2\nexit 1\n'}))
        self.assertEqual([], self.planted_scripts(lambda text: text, extra={"other/quiet.sh": "#!/bin/sh\nexit 0\n"}))

    def test_the_line_of_a_guard_is_read_in_any_quoting_and_number_of_words(self) -> None:
        """The words of an ``echo`` are joined by one space, as the shell joins them, in any quoting: the line that a service holds is compared with the line
        that its run writes, so a spelling must not hide an occurrence."""
        self.assertEqual(["a line", "another", "third one"], written_lines("echo \"a line\" >&2\necho 'another' >&2\necho third one >&2"))
        self.assertEqual(["a b c", "d e"], written_lines("echo 'a' \"b\" c >&2\necho d   e >&2"))
        self.assertEqual(["a b", "ab", " a", "a "], written_lines("echo 'a'\"\" b >&2\necho a''b >&2\necho '' a >&2\necho a \"\" >&2"))
        self.assertEqual(["x"], written_lines("echo 'x'>&2;exit 2"))
        # Words that are no fixed line (a variable) are no guard line.
        self.assertEqual([], written_lines('echo "a" "$name" >&2; exit 3'))

    def test_the_row_reader_takes_a_family_suffix_only_from_a_job_s_name(self) -> None:
        self.assertEqual("_timeout", family(ast.parse('f"{job}_timeout"', mode="eval").body))
        self.assertIsNone(family(ast.parse('f"{job}: timeout"', mode="eval").body))
        self.assertEqual("table_maintenance_timeout", row_text(ast.parse('f"{JOB}_timeout"', mode="eval").body, {"JOB": "table_maintenance"}))
        self.assertTrue(re.fullmatch(r"[a-z_]+", "".join(sorted(JOB_WORKLOADS))))


if __name__ == "__main__":
    unittest.main()
