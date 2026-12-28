"""The source check of design M4's one launch path: no runner of ``tests/e2e`` launches a container, volume, network, image, Compose project or cluster object
but through ``admitted_launch.launch`` (register, check free, launch).

Failure modes (written before the code), each with the rule that closes it.

1. A runner sends a launch command (``docker run``, ``docker create``, ``docker volume create``, ``docker network create``, ``docker build``, ``compose up``,
   ``compose run``, ``compose create``, ``kubectl create``, ``kubectl apply``) by its own call, so its name is neither registered nor checked free. Closed: each
   launch word of the source is found where a command's words are written (a list or tuple literal, or the arguments of a call), and it must stand inside the
   ``send`` argument of a ``launch`` call.
2. The words are built apart from the launch, in a variable or a function of their own, and so stand outside the ``send`` argument. Closed: such words count
   only when every use of the variable (bound once, by one plain or annotated assignment, in its function) or every reference of the function (in its module)
   stands inside a ``send`` argument; a second binding, a use outside a ``send`` argument (a branch of a conditional, a retry) or a reference that is passed on
   leaves the words unlaunched.
3. A ``send`` that holds the words is not the one of a ``launch`` call: a launch that is only named, or called under another name. Closed: the call is
   ``launch(...)``, ``launch_up(...)``, ``launch_one_off(...)``, ``launch_deployed_one_off(...)``, ``launch_recreate(...)`` or ``launch_again(...)``
   (alone or as an attribute of ``admitted_launch``) with the ``send`` at its own position (``SEND_POSITIONS``) or as ``send=``.
4. The ``send`` runs its command before the launch call (an eager ``send=docker("run", ...)``, an argument of a ``functools.partial``, a lambda's default,
   a call whose reply is kept under a name first), so the command goes out before any read of its names. Closed: words inside a ``send`` count only when
   they run once ``launch`` calls it (the body of the lambda that is the ``send`` or that a ``partial`` takes as it is, or the function that the ``send``
   names) or when Python runs nothing to build them: words that a ``partial`` takes for its own function, or a list or name with no call around it.
5. A runner writes the words of a Compose one-off itself (rule M4.3, lead, Dec 8 2026): the options that it passes (``--env-file``, ``-v``, ``--name``, a
   trailing ``--no-deps``) are read by the admission in one way and by Compose in another, and no source check can read every form. Closed: a runner on the
   one launch path writes no ``compose ... run`` words at all; ``free_form_runs`` finds each list, tuple or call that holds them, wherever it stands. The
   one-off is built by the shared helper from typed values (``tests.fast.compose_model``), and ``launch_one_off`` gives the built command to the runner's
   ``send``. A runner whose one-off is listed with its reason (``test_launch_names.FREE_FORM_ONE_OFFS``) is the only exception.
6. A helper that runs a command and then returns a lambda is taken for one that defers its command (``admitted(docker(...))`` where ``docker`` records the
   command before it returns a lambda). Closed: a function defers only when it does nothing but return a lambda, a ``partial`` or a function nested in it
   (``defers``); a statement before its return is a call that has run.
7. The words of a command are a call that runs a command (``docker(...)``) and the call's reply is passed to a helper that forwards its parameter to a launch
   function (``admitted(docker(...))``): the call has run before the helper's launch can read or refuse anything. Closed: a call's words never cross a helper
   boundary as launched; only a list or tuple of words does, which Python builds without running a command.
8. A runner gives a launch an executor of its own (``execute=`` of ``launch_up``, ``launch_one_off`` or ``launch_deployed_one_off``, ``start_built=`` of
   ``spark_launch.launch_in_slot``), directly, through a ``partial``, by unpacked options, or by replacing the executor on its module, so a Compose command
   of the launch starts with another environment than the target's closed one (rule M4.4; the Low of M4.4 round 1). Closed: ``seam_overrides`` flags each
   such keyword, each ``**`` unpacked into a launch function or the slot launch, and each assignment, ``setattr`` or ``patch.object`` of those names; a
   runner in ``tests/e2e`` holds none, and the launch takes the project's own ``compose_model.execute``. A launch function is found by every name that the
   source gives it in each scope: its own name or attribute, an ``import ... as`` alias, and a name that a plain or annotated assignment binds to it, to a
   ``partial`` of it (also one imported under another name) or to another such name; a name of one function says nothing of the same name in another,
   and a parameter or a local binding hides a name of an enclosing scope (``scope_takers``).
"""

from __future__ import annotations

import ast
import itertools
import re
from collections.abc import Collection, Iterator, Mapping, Sequence
from functools import cache
from pathlib import Path
from typing import NamedTuple

from tests.fast import docker_gate

E2E = Path(__file__).resolve().parents[1] / "e2e"

# The subcommands that make a resource, after the program word (or alone, at the start of a list or call that a runner's own docker or compose call takes).
DOCKER_LAUNCHES = frozenset({"run", "create", "build"})
KIND_LAUNCHES = {
    "volume": frozenset({"create"}),
    "network": frozenset({"create"}),
    "container": frozenset({"create", "run"}),
    "image": frozenset({"build"}),
    "buildx": frozenset({"build"}),
}
COMPOSE_LAUNCHES = frozenset({"up", "run", "create"})
KUBECTL_LAUNCHES = frozenset({"create", "apply", "run"})
PROGRAMS = {"docker": DOCKER_LAUNCHES, "compose": COMPOSE_LAUNCHES, "kubectl": KUBECTL_LAUNCHES}
# The Compose options that take a value, which a Compose command's subcommand stands after (``--project-name <name> --profile <profile> run``); a list
# whose first written word is one of them is the rest of a Compose command.
COMPOSE_OPTIONS = frozenset({"--project-name", "-p", "--profile", "--project-directory", "--file", "-f", "--env-file", "--ansi", "--progress", "--parallel"})


# The options of ``docker compose run`` that ``docker run`` has not: a list that opens with ``run`` and holds one is a Compose one-off, however its Compose
# options were passed.
COMPOSE_RUN_ONLY = frozenset({"--no-deps", "--no-TTY", "--service-ports", "--use-aliases", "--quiet-pull", "--remove-orphans", "--env-from-file"})

# The word that stands for an unpacked list (``*compose``) among the words of a command; no source text writes it.
UNPACKED = "\0*"


def constants(items: Sequence[ast.expr]) -> list[str | None]:
    """The words of a command as the source writes them: each constant text, ``UNPACKED`` for an unpacked list and ``None`` for anything else."""
    return [
        item.value if isinstance(item, ast.Constant) and isinstance(item.value, str) else UNPACKED if isinstance(item, ast.Starred) else None for item in items
    ]


def compose_subcommand(words: list[str | None], start: int) -> int | None:
    """The place of the subcommand of the Compose command whose options start at ``start``: the first word that is no option and no option's value. A word
    that the source does not write (``None``) stands for a value or an unpacked list of options."""
    index = start
    while index < len(words):
        word = words[index]
        if word in COMPOSE_OPTIONS:
            index += 2
        elif word is None or word == UNPACKED or word.startswith("-"):
            index += 1
        else:
            return index
    return None


class Launch(NamedTuple):
    """Where a command launches: its program (``docker``, ``compose``, ``kubectl``, a kind such as ``volume``, or an empty text where the source names none)
    and the place of the launch word among the words."""

    program: str
    place: int


def launches_after_options(program: str, words: list[str | None], start: int, launches: Collection[str]) -> list[Launch]:
    """Every launch that the words of the program whose own options start at ``start`` can be. No table says which options take a value, so a word after an
    option can be its value or the subcommand: the search goes on until a word that no option stands before, and each launch word up to there is one
    reading (``kubectl --warnings-as-errors run apply`` starts a pod named ``apply``). The likeliest comes first: that last word with its create
    (``container run``), then the last launch word."""
    found: list[Launch] = []
    option = False
    for index in range(start, len(words)):
        word = words[index]
        if word is not None and word != UNPACKED and not word.startswith("-"):
            if not option and index + 1 < len(words) and words[index + 1] in KIND_LAUNCHES.get(word, ()):
                return [Launch(word, index + 1), *found]
            if word in launches:
                found.insert(0, Launch(program, index))
            if not option:
                break
        option = is_option(word)
    return found


def is_option(word: str | None) -> bool:
    """Whether ``word`` is an option whose value can be the next word."""
    return word is not None and word.startswith("-") and "=" not in word


def launches_after(program: str, words: list[str | None], start: int) -> list[Launch]:
    """Every launch that ``program`` can be, whose own options start at ``start``."""
    if program == "compose":
        place = compose_subcommand(words, start)
        return [Launch(program, place)] if place is not None and words[place] in COMPOSE_LAUNCHES else []
    return launches_after_options(program, words, start, PROGRAMS[program])


def launches_of(words: list[str | None]) -> list[Launch]:
    """Every launch that ``words`` can be or hold, the likeliest first: a launch subcommand first, a program (``docker``, ``compose``, ``kubectl``) whose
    subcommand, after its own options, is a launch, or a kind and its create. This is the one reading of a command's words: every check takes the program
    and the place from it. A program's name right after an option is that option's value (``kubectl -n compose run``) unless nothing else makes the words a
    launch."""
    # The first word that the source writes, after only unpacked lists (``[*compose, *profile, "run", ...]``).
    written = next((index for index, word in enumerate(words) if word != UNPACKED), None)
    first = words[written] if written is not None else None
    if written is not None and first in DOCKER_LAUNCHES | COMPOSE_LAUNCHES | KUBECTL_LAUNCHES:
        # A text with a space right after it is prose (a record's case and step, ``expect("run", "protected execution", ...)``), not an option, image or
        # service, so the words are no command.
        following = words[written + 1] if written + 1 < len(words) else None
        return [Launch("", written)] if following is None or following == UNPACKED or " " not in following else []
    named = [index for index, word in enumerate(words) if word in PROGRAMS]
    values = [index for index in named if index and is_option(words[index - 1])]
    found = [launch for index in named if index not in values for launch in launches_after(str(words[index]), words, index + 1)]
    # The rest of a command whose first written word is an option: a Compose one (``[*compose, "--profile", ...]``) or one of another program.
    if written is not None and first is not None and first.startswith("-"):
        if first.partition("=")[0] in COMPOSE_OPTIONS:
            found.extend(launches_after("compose", words, written))
        found.extend(launches_after_options("", words, written, DOCKER_LAUNCHES | KUBECTL_LAUNCHES))
    found.extend(launch for index in values for launch in launches_after(str(words[index]), words, index + 1))
    pairs = enumerate(itertools.pairwise(words))
    found.extend(Launch(str(word), index + 1) for index, (word, following) in pairs if word in KIND_LAUNCHES and following in KIND_LAUNCHES[word])
    return found


def launch_of(words: list[str | None]) -> Launch | None:
    """The likeliest launch that ``words`` are or hold."""
    return next(iter(launches_of(words)), None)


def launch_word(words: list[str | None]) -> bool:
    """Whether ``words`` are, or hold, a launch."""
    return launch_of(words) is not None


def command_nodes(tree: ast.AST) -> Iterator[ast.AST]:
    """Each list, tuple and call of the source whose words are a launch."""
    for node in ast.walk(tree):
        items = node.elts if isinstance(node, (ast.List, ast.Tuple)) else node.args if isinstance(node, ast.Call) else None
        if items is not None and launch_word(constants(items)):
            yield node


# The functions of the one launch path: ``launch``, the Compose ``up``, one-off and recreate that go through it (``launch_up``, ``launch_one_off``,
# ``launch_recreate``), the one-off of a deployed project (``launch_deployed_one_off``) and the listed re-creation under an earlier name (``launch_again``).
LAUNCHES = frozenset({"launch", "launch_up", "launch_one_off", "launch_deployed_one_off", "launch_recreate", "launch_again", "launch_up_again"})
SEND_POSITIONS = {"launch": 3, "launch_up": 4, "launch_one_off": 4, "launch_deployed_one_off": 4, "launch_recreate": 5, "launch_again": 3, "launch_up_again": 4}


def is_launch_call(node: ast.AST) -> bool:
    if not isinstance(node, ast.Call):
        return False
    function = node.func
    return (isinstance(function, ast.Name) and function.id in LAUNCHES) or (
        isinstance(function, ast.Attribute) and function.attr in LAUNCHES and isinstance(function.value, ast.Name) and function.value.id == "admitted_launch"
    )


def called_name(call: ast.Call) -> str:
    return call.func.id if isinstance(call.func, ast.Name) else call.func.attr if isinstance(call.func, ast.Attribute) else ""


def send_of(call: ast.Call) -> ast.expr | None:
    for keyword in call.keywords:
        if keyword.arg == "send":
            return keyword.value
    # ``send`` is the fourth argument of ``launch`` and ``launch_again``, the fifth of ``launch_up`` (after the project and the services), of
    # ``launch_one_off`` and of ``launch_deployed_one_off`` (after the target and the typed one-off), and the sixth of ``launch_recreate``.
    position = SEND_POSITIONS.get(called_name(call), 3)
    return call.args[position] if len(call.args) > position else None


def parents_of(tree: ast.AST) -> dict[ast.AST, ast.AST]:
    return {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}


def is_partial(node: ast.AST) -> bool:
    """Whether ``node`` is a call of ``functools.partial`` (or ``partial``), which defers its function and arguments to its own later call."""
    if not isinstance(node, ast.Call):
        return False
    function = node.func
    return (isinstance(function, ast.Name) and function.id == "partial") or (isinstance(function, ast.Attribute) and function.attr == "partial")


def builds_without_a_call(path: list[ast.AST]) -> bool:
    """Whether Python runs nothing to build the words at the start of ``path`` up to its end: no call is them or stands around them."""
    return not any(isinstance(step, ast.Call) for step in path)


def deferred(path: list[ast.AST], send: ast.AST) -> bool:
    """Whether the words at the start of ``path`` (from them up to the ``send`` expression) run only once ``launch`` calls the ``send`` (failure mode 4).
    Python runs every argument of a ``partial`` and every default of a lambda while it builds the ``send``; only a lambda's body waits."""
    if isinstance(send, (ast.Name, ast.Attribute)):
        return True
    if isinstance(send, ast.Lambda):
        waiting = [send]
    elif isinstance(send, ast.Call) and is_partial(send):
        if path[0] is send:
            return True
        waiting = [value for value in [*send.args, *(keyword.value for keyword in send.keywords)] if isinstance(value, ast.Lambda)]
    else:
        return False
    return any(step is lambda_.body for lambda_ in waiting for step in path) or builds_without_a_call(path[:-1])


def within_send(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> bool:
    """Whether ``node`` stands inside the ``send`` argument of a ``launch`` call, where it runs only once the launch calls the ``send``."""
    path = [node]
    child, parent = node, parents.get(node)
    while parent is not None:
        if is_launch_call(parent) and send_of(parent) is child:  # type: ignore[arg-type]
            return deferred(path, child)
        if isinstance(parent, ast.keyword) and parent.arg == "send" and is_launch_call(parents.get(parent)):  # type: ignore[arg-type]
            return deferred(path, child)
        child, parent = parent, parents.get(parent)
        path.append(child)
    return False


def enclosing(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> ast.AST | None:
    """The function or lambda whose body runs ``node``. A parameter's default runs where its function or lambda is made, not inside it."""
    child, parent = node, parents.get(node)
    while parent is not None:
        if isinstance(parent, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)) and child is not parent.args:
            return parent
        child, parent = parent, parents.get(parent)
    return None


def bound_name(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> str | None:
    """The variable that one plain or annotated assignment binds to an expression that holds ``node``, when there is one."""
    child, parent = node, parents.get(node)
    while parent is not None and not isinstance(parent, (ast.stmt, ast.Lambda)):
        child, parent = parent, parents.get(parent)
    if isinstance(parent, ast.Assign) and parent.value is child and len(parent.targets) == 1 and isinstance(parent.targets[0], ast.Name):
        return parent.targets[0].id
    if isinstance(parent, ast.AnnAssign) and parent.value is child and isinstance(parent.target, ast.Name):
        return parent.target.id
    return None


def bindings(scope: ast.AST, name: str) -> int:
    """How often ``name`` is bound in ``scope``: by an assignment of any form, a loop, a ``with``, a walrus, an import or a parameter."""
    stored = [node for node in ast.walk(scope) if isinstance(node, ast.Name) and node.id == name and isinstance(node.ctx, (ast.Store, ast.Del))]
    return len(stored) + sum(1 for node in ast.walk(scope) if isinstance(node, ast.arg) and node.arg == name)


Scope = ast.FunctionDef | ast.AsyncFunctionDef


def variable_launched(name: str, scope: Scope, tree: ast.AST, parents: dict[ast.AST, ast.AST], seen: frozenset[ast.AST]) -> bool:
    """Whether ``name``, bound once in ``scope``, is used at least once and only where its words are launched."""
    uses = [node for node in ast.walk(scope) if isinstance(node, ast.Name) and node.id == name and isinstance(node.ctx, ast.Load)]
    return bindings(scope, name) == 1 and bool(uses) and all(launched(use, tree, parents, seen) for use in uses)


def function_launched(function: Scope, tree: ast.AST, parents: dict[ast.AST, ast.AST], seen: frozenset[ast.AST]) -> bool:
    """Whether the function ``function``, defined once where it is defined, is referenced at least once and only by calls whose words are launched. A
    function nested in another is referenced only inside that one; any other is referenced anywhere in its module, also as a method."""
    name = function.name
    home = enclosing(function, parents)
    within = home if isinstance(home, (ast.FunctionDef, ast.AsyncFunctionDef)) else tree
    references = [
        node
        for node in ast.walk(within)
        if (isinstance(node, ast.Name) and node.id == name and isinstance(node.ctx, ast.Load)) or (isinstance(node, ast.Attribute) and node.attr == name)
    ]
    defined = sum(1 for node in ast.walk(within) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name)
    calls = [parents.get(node) for node in references]
    called = all(isinstance(call, ast.Call) and call.func is node for call, node in zip(calls, references, strict=True))
    return defined == 1 and bool(references) and called and all(launched(call, tree, parents, seen) for call in calls if call is not None)


def callee(call: ast.Call, tree: ast.AST) -> Scope | None:
    """The one function of the module that ``call`` names (by its name or its attribute), or ``None`` when there is none or more than one."""
    name = call.func.id if isinstance(call.func, ast.Name) else call.func.attr if isinstance(call.func, ast.Attribute) else None
    found = [node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name]
    return found[0] if len(found) == 1 else None


def parameter_of(function: Scope, call: ast.Call, node: ast.AST) -> str | None:
    """The parameter of ``function`` that takes ``node`` in ``call``: its own positional parameter, or the one that gathers the rest (``*arguments``).
    Words written in the call's own arguments go to that rest parameter."""
    rest = function.args.vararg.arg if function.args.vararg is not None else None
    if node is call:
        return rest
    if node not in call.args:
        return None
    named = [argument.arg for argument in (*function.args.posonlyargs, *function.args.args)]
    if isinstance(call.func, ast.Attribute) and named[:1] in (["self"], ["cls"]):
        named = named[1:]
    before = call.args[: call.args.index(node)]
    if any(isinstance(argument, ast.Starred) for argument in before):
        return None
    index = len(before)
    return named[index] if index < len(named) and not isinstance(node, ast.Starred) else rest


def passed_launched(call: ast.Call, holder: ast.AST, tree: ast.AST, parents: dict[ast.AST, ast.AST], seen: frozenset[ast.AST]) -> bool:
    """Whether what ``holder`` gives to ``call``, a call of a function of the module, is launched there: the parameter that takes it is bound once and
    used at least once, each use launched."""
    function = callee(call, tree)
    if function is None or function in seen:
        return False
    parameter = parameter_of(function, call, holder)
    if parameter is None:
        return False
    uses = [use for use in ast.walk(function) if isinstance(use, ast.Name) and use.id == parameter and isinstance(use.ctx, ast.Load)]
    return bindings(function, parameter) == 1 and bool(uses) and all(launched(use, tree, parents, seen | {function}) for use in uses)


def own_returns(function: Scope) -> list[ast.Return]:
    """The ``return`` statements of ``function`` itself, none of a function or lambda nested in it."""
    found: list[ast.Return] = []
    pending: list[ast.AST] = list(function.body)
    while pending:
        node = pending.pop()
        if isinstance(node, ast.Return):
            found.append(node)
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            pending.extend(ast.iter_child_nodes(node))
    return found


def defers(function: Scope, tree: ast.AST, seen: frozenset[ast.AST]) -> bool:
    """Whether ``function`` does nothing but return something that runs nothing when the function is called: a lambda, a ``partial``, a function nested
    in it, or the reply of another module function that does the same. A function with any other statement (a call that records or runs the command before
    it returns its lambda) or that returns anything else may have run a command by then."""
    nested = {node.name for node in ast.walk(function) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node is not function}
    returns = own_returns(function)
    plain = all(
        isinstance(statement, (ast.Return, ast.FunctionDef, ast.AsyncFunctionDef))
        or (isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Constant))
        for statement in function.body
    )

    def deferred(value: ast.expr | None) -> bool:
        if isinstance(value, ast.Lambda) or (value is not None and is_partial(value)):
            return True
        if isinstance(value, ast.Name):
            return value.id in nested
        if isinstance(value, ast.Call):
            other = callee(value, tree)
            return other is not None and other not in seen and defers(other, tree, seen | {function})
        return False

    return plain and bool(returns) and all(deferred(item.value) for item in returns)


def argument_launched(node: ast.AST, tree: ast.AST, parents: dict[ast.AST, ast.AST], seen: frozenset[ast.AST]) -> bool:
    """Whether the words of ``node`` are launched by a function of the module that takes them: words written in the arguments of its own call (``node``
    is that call), or ``node`` given whole, or unpacked, as an argument of another call."""
    if isinstance(node, ast.Call) and passed_launched(node, node, tree, parents, seen):
        return True
    if isinstance(node, ast.Call) and not is_partial(node):
        # A call has run when its reply is passed on: no helper's launch can refuse what that call already sent (failure mode 7), but a call of a function
        # that only makes a deferred maker (a lambda, a partial, a nested function) runs nothing.
        maker = callee(node, tree)
        if maker is None or not defers(maker, tree, frozenset()):
            return False
    holder, target = node, parents.get(node)
    if isinstance(target, ast.Starred):
        holder, target = target, parents.get(target)
    return isinstance(target, ast.Call) and holder is not target.func and passed_launched(target, holder, tree, parents, seen)


def launched(node: ast.AST, tree: ast.AST, parents: dict[ast.AST, ast.AST], seen: frozenset[ast.AST] = frozenset()) -> bool:
    """Whether the launch words of ``node`` reach a launch only through a ``send`` argument (failure modes 1 to 3): directly, through a variable bound
    once, or through the calls of the one function that holds them, each followed as far as it goes and none twice."""
    if within_send(node, parents) or argument_launched(node, tree, parents, seen):
        return True
    scope = enclosing(node, parents)
    if isinstance(scope, ast.Lambda) and scope not in seen:
        # A lambda that holds the words is launched where the lambda itself goes: into a send, or into a function that sends it.
        return launched(scope, tree, parents, seen | {scope})
    if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)) or scope in seen:
        return False
    # A call whose reply is bound to a name ran at that statement, wherever the name goes later.
    name = None if isinstance(node, ast.Call) else bound_name(node, parents)
    if name is not None and variable_launched(name, scope, tree, parents, seen | {scope}):
        return True
    return function_launched(scope, tree, parents, seen | {scope})


def unlaunched(source: str) -> list[int]:
    """The line of each launch of ``source`` that does not go through ``admitted_launch.launch``."""
    tree = ast.parse(source)
    parents = parents_of(tree)
    return sorted({node.lineno for node in command_nodes(tree) if not launched(node, tree, parents)})  # type: ignore[attr-defined]


@cache
def statements(source: str) -> list[tuple[int, int]]:
    """The first and the last line of each statement of ``source``, without the body of one that has a body."""
    found = [node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.stmt)]
    return [(node.lineno, max(node.lineno, node.body[0].lineno - 1) if hasattr(node, "body") else node.end_lineno or node.lineno) for node in found]


def flagged_text(lines: list[str], line: int) -> str:
    """The whole statement that a flagged line stands in, its lines joined by one space: an entry of a list of exceptions names every word of its command."""
    first, last = max((span for span in statements("\n".join(lines)) if span[0] <= line <= span[1]), default=(line, line))
    return " ".join(text.strip() for text in lines[first - 1 : last])


def compose_one_off(node: ast.AST, words: list[str | None]) -> bool:
    """Whether ``words`` are a ``docker compose run``: ``run`` after the ``compose`` word, a Compose option or an unpacked Compose command, or in a call of
    a Compose helper."""
    launch = launch_of(words)
    if launch is None or words[launch.place] != "run" or launch.program in ("kubectl", "container"):
        return False
    before = words[: launch.place]
    # An option with its value attached (``--file=x.yml``) is a Compose option too; so is a list that opens with ``run`` and holds an option of Compose's run.
    attached = any(word is not None and word.partition("=")[0] in COMPOSE_OPTIONS and "=" in word for word in before)
    bare = words[0] == "run" and any(word in COMPOSE_RUN_ONLY for word in words[1:])
    if launch.program == "compose" or any(word in COMPOSE_OPTIONS for word in before) or attached or bare:
        return True
    if "docker" in before:
        return UNPACKED in before[before.index("docker") :]
    return UNPACKED in before or (isinstance(node, ast.Call) and "compose" in called_name(node))


def free_form_runs(source: str) -> list[int]:
    """The line of each ``compose ... run`` that ``source`` writes as words (rule M4.3): a runner on typed launches passes typed values and writes none."""
    found = set()
    for node in command_nodes(ast.parse(source)):
        items = node.elts if isinstance(node, (ast.List, ast.Tuple)) else node.args  # type: ignore[attr-defined]
        if compose_one_off(node, constants(items)):
            found.add(node.lineno)  # type: ignore[attr-defined]
    return sorted(found)


def runner_problems(folder: Path, skip: Sequence[str] = ()) -> dict[str, list[int]]:
    """Each runner of ``folder`` with the lines of its launches that do not go through the one launch function."""
    found = {}
    for path in sorted(folder.glob("*.py")):
        if path.stem in skip:
            continue
        lines = unlaunched(path.read_text())
        if lines:
            found[path.stem] = lines
    return found


# The executors that a launch takes as a seam for the tests of the shared module (failure mode 8), and the functions that take them.
SEAMS = frozenset({"execute", "start_built"})
SEAM_TAKERS = frozenset({*LAUNCHES, "launch_in_slot"})
REPLACERS = frozenset({"setattr", "object"})
# The nodes that open a scope of names of their own, inside the module.
NESTED = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)


def own_nodes(scope: ast.AST) -> Iterator[ast.AST]:
    """The nodes of ``scope`` outside the scopes nested in it; the node of a nested scope is one of them."""
    waiting = list(ast.iter_child_nodes(scope))
    while waiting:
        node = waiting.pop()
        yield node
        if not isinstance(node, NESTED):
            waiting.extend(ast.iter_child_nodes(node))


def partial_names(tree: ast.AST) -> frozenset[str]:
    """``partial`` and each name that the source gives it: an import alias (``from functools import partial as bind``) and a name bound to it."""
    names = {"partial"}
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            names.update(alias.asname for alias in node.names if alias.asname and alias.name.rpartition(".")[2] == "partial")
        elif isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None and referenced(node.value, frozenset()) == "partial":
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(target.id for target in targets if isinstance(target, ast.Name))
    return frozenset(names)


def referenced(node: ast.AST, partials: frozenset[str]) -> str:
    """The name that ``node`` refers to: a plain name, the last part of an attribute, or the function that a call of one of ``partials`` takes."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Call) and called_name(node) in partials and node.args:
        return referenced(node.args[0], partials)
    return ""


def own_bindings(scope: ast.AST) -> tuple[set[str], list[tuple[str, ast.AST]], list[tuple[str, str]]]:
    """What ``scope`` binds itself: every local name (a parameter, an assignment or other store, a function or class, an import), each name that a plain or
    annotated assignment binds with its value, and each name that an import binds with the last part of the imported name."""
    local: set[str] = set()
    assigned: list[tuple[str, ast.AST]] = []
    imported: list[tuple[str, str]] = []
    if isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        arguments = scope.args
        parameters = [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs, arguments.vararg, arguments.kwarg]
        local.update(parameter.arg for parameter in parameters if parameter is not None)
    for node in own_nodes(scope):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            local.add(node.id)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            local.add(node.name)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                name = alias.asname or alias.name.partition(".")[0]
                local.add(name)
                imported.append((name, alias.name.rpartition(".")[2]))
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            assigned.extend((target.id, node.value) for target in targets if isinstance(target, ast.Name))
    return local, assigned, imported


def scope_takers(scope: ast.AST, inherited: frozenset[str], partials: frozenset[str]) -> frozenset[str]:
    """The names that call a function of ``SEAM_TAKERS`` in ``scope`` (failure mode 8): those of the enclosing scopes (``inherited``) that the scope does not
    bind itself, an import of one under its own name or an alias, and a name that a plain or annotated assignment binds to one of them, to a ``partial`` of
    one or to another such name, followed to its end. A parameter or a local binding to anything else hides a name of an enclosing scope."""
    local, assigned, imported = own_bindings(scope)
    takers = (set(inherited) - local) | {name for name, base in imported if base in SEAM_TAKERS}
    while True:
        found = takers | {name for name, value in assigned if referenced(value, partials) in takers}
        if found == takers:
            return frozenset(takers)
        takers = found


def scopes_with_takers(scope: ast.AST, inherited: frozenset[str], partials: frozenset[str]) -> Iterator[tuple[ast.AST, frozenset[str]]]:
    """Each scope of ``scope``, itself first, with the names that call a launch function in it (``scope_takers``)."""
    takers = scope_takers(scope, inherited, partials)
    yield scope, takers
    for node in own_nodes(scope):
        if isinstance(node, NESTED):
            yield from scopes_with_takers(node, takers, partials)


def replaces_a_seam(node: ast.AST, takers: frozenset[str], partials: frozenset[str]) -> bool:
    """Whether ``node`` gives a launch an executor of a runner's own: a keyword of ``SEAMS``, options unpacked into a call of a launch function (a name of
    ``takers``, an attribute of ``SEAM_TAKERS``) or of a ``partial`` (one of ``partials``), an assignment to an attribute of a ``SEAMS`` name, or a
    ``setattr`` or ``patch.object`` of one."""
    if isinstance(node, ast.Call):
        if any(keyword.arg in SEAMS for keyword in node.keywords):
            return True
        function = node.func
        launches = (isinstance(function, ast.Name) and function.id in takers | partials) or (
            isinstance(function, ast.Attribute) and function.attr in SEAM_TAKERS | {"partial"}
        )
        if launches and any(keyword.arg is None for keyword in node.keywords):
            return True
        return called_name(node) in REPLACERS and any(isinstance(item, ast.Constant) and item.value in SEAMS for item in node.args)
    if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        return any(isinstance(target, ast.Attribute) and target.attr in SEAMS for target in targets)
    return False


def seam_overrides(source: str) -> list[int]:
    """The line of each place where ``source`` gives a launch an executor of its own (failure mode 8), each name resolved in its own scope."""
    tree = ast.parse(source)
    partials = partial_names(tree)
    return sorted(
        {
            node.lineno  # type: ignore[attr-defined]
            for scope, takers in scopes_with_takers(tree, SEAM_TAKERS, partials)
            for node in own_nodes(scope)
            if replaces_a_seam(node, takers, partials)
        }
    )


# Rule M4.2 (the run context): the functions of a cleanup or a read-back by their name, the calls whose arguments are one (a cleaner and its adapters, a
# removal by kinds, a slot's teardown) and the places of the two that ``run_minimal.minimal_run`` takes.
CLEANUP_NAME = re.compile(r"_?(teardown|clean|read_back|remove|removal|down|sweep)\w*")
CLEANUP_TAKERS = frozenset({"Cleaner", "remove_registered", "end_own_slot"})
MINIMAL_PLACES = (2, 3)
MINIMAL_KEYWORDS = frozenset({"teardown", "read_back"})
CONTEXT_TYPES = frozenset({"RunContext", "DockerTarget"})
DAEMON_WORDS = frozenset({"DOCKER_HOST", "DOCKER_CONTEXT"})
SUBPROCESS_STARTS = frozenset({"run", "Popen", "check_output", "check_call", "call"})
Definition = ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef


def code_nodes(node: ast.AST) -> Iterator[ast.AST]:
    """``node`` and each node in it that runs: a function's annotations name types and run nothing of them."""
    yield node
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        defaults = [*node.args.defaults, *(value for value in node.args.kw_defaults if value is not None)]
        inside: list[ast.AST] = [*defaults, *([node.body] if isinstance(node, ast.Lambda) else node.body)]
    elif isinstance(node, ast.AnnAssign):
        inside = [node.target, *([node.value] if node.value is not None else [])]
    else:
        inside = list(ast.iter_child_nodes(node))
    for child in inside:
        yield from code_nodes(child)


def cleanup_roots(tree: ast.AST, defined: dict[str, list[Definition]]) -> list[ast.AST]:
    """Where a cleanup or a read-back of the source starts."""
    roots: list[ast.AST] = [node for name, found in defined.items() if CLEANUP_NAME.fullmatch(name) for node in found if not isinstance(node, ast.ClassDef)]
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = called_name(node)
        if name in CLEANUP_TAKERS:
            roots += [*node.args, *(keyword.value for keyword in node.keywords)]
        elif name == "minimal_run":
            roots += [node.args[place] for place in MINIMAL_PLACES if place < len(node.args)]
            roots += [keyword.value for keyword in node.keywords if keyword.arg in MINIMAL_KEYWORDS]
    return roots


def reached_from(
    roots: Sequence[ast.AST], defined: dict[str, list[Definition]], methods: Collection[ast.AST], nested: Collection[ast.AST]
) -> Iterator[ast.AST]:
    """Each node that runs from ``roots``: theirs, and those of every function, method and class of the module that they name, at any depth. An attribute is
    followed wherever the module defines its name, so a method counts when a cleanup calls it on any object; a plain name never names one of ``methods``, so
    a variable called ``run`` reaches no ``run`` method, and an attribute names none of the functions ``nested`` in another."""
    waiting: list[ast.AST] = list(roots)
    seen: set[ast.AST] = set()
    while waiting:
        for node in code_nodes(waiting.pop()):
            if node in seen:
                continue
            seen.add(node)
            yield node
            if isinstance(node, ast.Name):
                waiting += [found for found in defined.get(node.id, []) if found not in methods and found not in seen]
            elif isinstance(node, ast.Attribute):
                waiting += [found for found in defined.get(node.attr, []) if found not in nested and found not in seen]


def of_the_run_context(value: ast.expr | None) -> bool:
    """Whether ``value``, the environment of a command, is the run's own: ``docker_env()``, ``docker_env(declared=...)`` or a built command's."""
    if not isinstance(value, ast.Call):
        return False
    if called_name(value) == "docker_env":
        return not value.args and all(keyword.arg == "declared" for keyword in value.keywords)
    given = value.args[0] if called_name(value) == "dict" and len(value.args) == 1 else None
    return isinstance(given, ast.Attribute) and given.attr == "environment"


def command_line(call: ast.Call) -> list[ast.expr] | None:
    """The words of the command that ``call`` starts, the program first and then what stands for the rest, or None when it starts none. A ``subprocess`` call
    whose command line the source does not write as a list gives no word."""
    name, words = called_name(call), list(call.args)
    started = words[0] if name == "admitted_start" and words else None
    if isinstance(started, (ast.Name, ast.Attribute)):
        words.pop(0)
        name = started.id if isinstance(started, ast.Name) else started.attr
    function = call.func
    if isinstance(function, ast.Attribute) and isinstance(function.value, ast.Name) and function.value.id == "subprocess" and name in SUBPROCESS_STARTS:
        line = words[0] if words else None
        if not isinstance(line, (ast.List, ast.Tuple)) or not line.elts:
            return []
        return [line.elts[0], ast.List(elts=line.elts[1:])]
    if isinstance(function, ast.Attribute) and isinstance(function.value, ast.Name) and (function.value.id, name) == ("proven_gate", "launch"):
        # The launcher of the file-owner gate takes its command line whole, the program first.
        line = words[0] if words else None
        if not isinstance(line, (ast.List, ast.Tuple)) or not line.elts:
            return []
        rest = line.elts[1:]
        return [line.elts[0], rest[0].value if len(rest) == 1 and isinstance(rest[0], ast.Starred) else ast.List(elts=rest)]
    return words if name == "run_command" else None


# The programs that are the Docker CLI, by the last part of their path, and the programs that start one of them from their own words.
DOCKER_PROGRAMS = frozenset({"docker", "docker-compose"})
WRAPPERS = docker_gate.WRAPPERS | {"docker-compose", "ansible-playbook"}
Bindings = dict[str, list[ast.AST]]


def program_names(value: ast.AST, bound: Bindings) -> set[str]:
    """The last part of each text that ``value`` writes, or that a name in it holds by ``bound``: the names of the programs that the value can be, a path's
    too (``"/usr/bin/docker"``, ``BIN / "docker"``, ``shutil.which("docker")``)."""
    nodes = list(ast.walk(value))
    nodes += [node for held in list(nodes) if isinstance(held, ast.Name) for given in bound.get(held.id, []) for node in ast.walk(given)]
    return {node.value.rpartition("/")[2] for node in nodes if isinstance(node, ast.Constant) and isinstance(node.value, str)}


def written_program(word: ast.AST) -> str | None:
    """The name of the program that ``word`` writes as one text, the last part of its path, or None for anything else."""
    return word.value.rpartition("/")[2] if isinstance(word, ast.Constant) and isinstance(word.value, str) else None


def reaches_docker(call: ast.Call, bound: Bindings | None = None) -> bool:
    """Whether ``call`` starts a command that is, or can be, one of Docker: the Docker CLI by its name or by any path, one under ``sudo`` or ``env``, or a
    program that the source does not write. ``bound`` is what the names of its scope hold."""
    words = command_line(call)
    if words is None:
        return False
    if not words:
        return True
    if not isinstance(words[0], ast.Constant):
        # A program that a call writes (the path of this project's own Python) is no program that a caller's words choose: it counts only when it names Docker.
        return not isinstance(words[0], ast.Call) or bool(program_names(words[0], bound or {}) & DOCKER_PROGRAMS)
    program = written_program(words[0])
    if program in DOCKER_PROGRAMS:
        return True
    if program not in WRAPPERS:
        return False
    rest = words[1] if len(words) > 1 else None
    return not isinstance(rest, (ast.List, ast.Tuple)) or any(written_program(item) in DOCKER_PROGRAMS for item in rest.elts)


def of_the_recorded_endpoint(value: ast.AST) -> bool:
    """Whether ``value`` is the endpoint of the run record as this process holds it: ``CONTEXT.endpoint()``."""
    if not isinstance(value, ast.Call) or value.args or not isinstance(value.func, ast.Attribute) or value.func.attr != "endpoint":
        return False
    owner = value.func.value
    return (owner.attr if isinstance(owner, ast.Attribute) else owner.id if isinstance(owner, ast.Name) else "") == "CONTEXT"


def written_words(items: Sequence[ast.expr]) -> list[str | None]:
    """The text of each word of ``items``, those of a list that is spread in place too: the first part of a word that the source builds, and None for one that
    the source does not write."""
    words: list[str | None] = []
    for item in items:
        if isinstance(item, ast.Starred) and isinstance(item.value, (ast.List, ast.Tuple)):
            words += written_words(item.value.elts)
            continue
        first = item.values[0] if isinstance(item, ast.JoinedStr) and item.values else item
        words.append(first.value if isinstance(first, ast.Constant) and isinstance(first.value, str) else None)
    return words


def selects_a_daemon(items: Sequence[ast.expr]) -> bool:
    """Whether the words ``items`` of a Docker command do not start with a subcommand (``docker_gate.leading_problem``): only the run record's endpoint may
    come before it."""
    return docker_gate.leading_problem(written_words(items), endpoint=len(items) > 1 and of_the_recorded_endpoint(items[1]))


def daemon_option(words: Sequence[ast.expr], bound: Bindings) -> bool:
    """Whether the command of ``words`` is the Docker CLI with a global option that selects a daemon, its words written in place or held by a name."""
    if len(words) < 2 or not program_names(words[0], bound) & DOCKER_PROGRAMS:
        return False
    held = bound.get(words[1].id, []) if isinstance(words[1], ast.Name) else [words[1]]
    return any(isinstance(value, (ast.List, ast.Tuple)) and selects_a_daemon(value.elts) for value in held)


def sudo_without_the_daemon(words: Sequence[ast.expr], scope: ast.AST, bound: Bindings) -> bool:
    """Whether the command of ``words`` has a program that a name holds and that name is bound to ``sudo`` somewhere in the scope. sudo resets the
    environment, so only the Docker step gate, which gives Docker the run's daemon as its own option, starts a command under sudo (rule G1)."""
    program = words[0] if words else None
    if not isinstance(program, ast.Name):
        return False
    for node in own_nodes(scope):
        if not isinstance(node, ast.Assign) or not isinstance(node.value, ast.Tuple):
            continue
        for target in node.targets:
            if not isinstance(target, ast.Tuple) or len(target.elts) != len(node.value.elts):
                continue
            named = [item.id if isinstance(item, ast.Name) else None for item in target.elts]
            if program.id in named and written_program(node.value.elts[named.index(program.id)]) == "sudo":
                return True
    return any(written_program(value) == "sudo" for value in bound.get(program.id, []))


def composed_container_names(source: str) -> list[int]:
    """The lines of ``source`` that write the name of a Compose service's container by hand (``f"{project}-{service}-1"``): a service can name its container
    itself, so the name is the one of the run record (``run_registry.effective_container``)."""
    lines = set()
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.JoinedStr) or len(node.values) < 2:
            continue
        first, second, last = node.values[0], node.values[1], node.values[-1]
        if not isinstance(first, ast.FormattedValue) or "project" not in ast.unparse(first.value):
            continue
        dashed = isinstance(second, ast.Constant) and str(second.value).startswith("-")
        if dashed and isinstance(last, ast.Constant) and str(last.value).endswith("-1"):
            lines.add(node.lineno)
    return sorted(lines)


def environment_of_its_own(node: ast.AST, imported: frozenset[str]) -> bool:
    """Whether ``node`` builds or reads an environment, or resolves a daemon, apart from the run's context. ``imported`` are the names that the source imports
    from ``os``."""
    if isinstance(node, ast.Attribute):
        return isinstance(node.value, ast.Name) and node.value.id == "os" and node.attr in ("environ", "getenv")
    if isinstance(node, ast.Name):
        return node.id in imported
    if isinstance(node, ast.Constant):
        return isinstance(node.value, str) and node.value in DAEMON_WORDS
    if not isinstance(node, ast.Call):
        return False
    name, function = called_name(node), node.func
    owner = function.value if isinstance(function, ast.Attribute) else None
    owner_name = owner.id if isinstance(owner, ast.Name) else owner.attr if isinstance(owner, ast.Attribute) else ""
    if name in CONTEXT_TYPES or name == "docker_environment" or (name == "resolve" and owner_name in CONTEXT_TYPES):
        return True
    if name == "docker_env":
        return bool(node.args) or any(keyword.arg != "declared" for keyword in node.keywords)
    if reaches_docker(node):
        return not of_the_run_context(next((keyword.value for keyword in node.keywords if keyword.arg == "env"), None))
    return False


# The programs that start Docker themselves, on the daemon that their own environment names: a shell, Ansible, this project's group, admission, capacity and
# host starter commands, and the targets of ``make`` that run the group commands.
STARTING_PROGRAMS = frozenset({"ansible-playbook", "bash", "sh"})
STARTING_MODULES = frozenset({"scripts.stack.admission", "scripts.stack.capacity_sampler", "scripts.stack.groups", "scripts.stack.host_starter"})
GROUP_TARGET = "group-"


def starts_a_starter(words: Sequence[ast.expr], bound: Bindings) -> bool:
    """Whether the command of ``words`` is a program that starts Docker itself. A word that a name of ``bound`` holds is read too."""
    nodes = [node for word in words[1:] for node in ast.walk(word)]
    nodes += [node for held in list(nodes) if isinstance(held, ast.Name) for value in bound.get(held.id, []) for node in ast.walk(value)]
    texts = [node.value for node in nodes if isinstance(node, ast.Constant) and isinstance(node.value, str)]
    # The program's name, also where it is the last part of a path that the source builds or that a name holds.
    named = [words[0], *(bound.get(words[0].id, []) if isinstance(words[0], ast.Name) else [])]
    written = {node.value.rpartition("/")[2] for value in named for node in ast.walk(value) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    if written & STARTING_PROGRAMS:
        return True
    if "make" in written:
        return any(text.startswith(GROUP_TARGET) for text in texts)
    return any(text in STARTING_MODULES for text in texts)


def on_the_runs_daemon(value: ast.AST | None, bound: Bindings, returned: Mapping[str, Sequence[ast.AST | None]]) -> bool:
    """Whether ``value``, the environment of a command, names the daemon of the run: what ``docker_env`` gives, a built command's environment, a dict that
    unpacks one of them and names no daemon after it, a name of ``bound`` that only ever holds one, or what a function of the module gives back when each of
    its returns is one (``returned``)."""
    if isinstance(value, ast.Call):
        name = called_name(value)
        if name == "docker_env":
            return True
        if name == "dict":
            return len(value.args) == 1 and isinstance(value.args[0], ast.Attribute) and value.args[0].attr == "environment"
        found = returned.get(name, [])
        return bool(found) and all(on_the_runs_daemon(given, {}, {}) for given in found)
    if isinstance(value, ast.Name):
        held = bound.get(value.id, [])
        return bool(held) and all(on_the_runs_daemon(given, {}, returned) for given in held)
    if isinstance(value, ast.Dict):
        places = [place for place, key in enumerate(value.keys) if key is None and on_the_runs_daemon(value.values[place], bound, returned)]
        after = value.keys[places[-1] + 1 :] if places else []
        return bool(places) and all(isinstance(key, ast.Constant) and key.value not in DAEMON_WORDS for key in after)
    return False


def scopes_with_bindings(scope: ast.AST, inherited: Bindings) -> Iterator[tuple[ast.AST, Bindings]]:
    """Each scope of ``scope``, itself first, with what each name that an assignment binds holds in it. A name that the scope binds in any other way, such as a
    parameter, holds nothing that the source shows."""
    local, assigned, _ = own_bindings(scope)
    bound: Bindings = {name: values for name, values in inherited.items() if name not in local}
    for name, value in assigned:
        bound.setdefault(name, []).append(value)
    yield scope, bound
    for node in own_nodes(scope):
        if isinstance(node, NESTED):
            yield from scopes_with_bindings(node, bound)


def docker_paths(tree: ast.AST, apart: Collection[ast.AST]) -> set[int]:
    """The line of each command of the source, wherever it stands, that is or can start one of Docker and is not given the daemon of the run: an adapter that
    a cleaner is handed from another module, and a command that dispatches to Docker through ``make`` or a program of this project, run outside every
    function that a cleanup names. A command under ``sudo``, which resets the environment, is given the daemon only by the words of a sudo helper of
    ``run_registry``, also when a name holds the program; and a global option of the Docker CLI that selects a daemon is flagged unless it names the run
    record's endpoint. The nodes of ``apart`` are not scanned."""
    returned: dict[str, list[ast.AST | None]] = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            returned.setdefault(node.name, []).extend(given.value for given in own_nodes(node) if isinstance(given, ast.Return))
    lines: set[int] = set()
    for scope, bound in scopes_with_bindings(tree, {}):
        for node in own_nodes(scope):
            if not isinstance(node, ast.Call) or node in apart:
                continue
            words = command_line(node)
            if words is None or not (reaches_docker(node, bound) or (words and starts_a_starter(words, bound))):
                continue
            environment = next((keyword.value for keyword in node.keywords if keyword.arg == "env"), None)
            if words and written_program(words[0]) == "sudo":
                # sudo resets the environment: a Docker command under sudo is the Docker step gate's alone (rule G1).
                given = False
            else:
                given = on_the_runs_daemon(environment, bound, returned) and not sudo_without_the_daemon(words, scope, bound)
            if not given or daemon_option(words, bound):
                lines.add(node.lineno)
    return lines


def own_environments(source: str) -> list[int]:
    """The lines of ``source`` where a cleanup or a read-back, or anything of the module that one reaches, builds an environment or resolves a daemon of its
    own, and the lines of every command of the source that can reach Docker without the run's daemon (``docker_paths``) (rule M4.2: one run context for every
    Docker path, cleanup and read-back)."""
    tree = ast.parse(source)
    defined: dict[str, list[Definition]] = {}
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            defined.setdefault(node.name, []).append(node)
        elif isinstance(node, ast.ImportFrom) and node.module == "os":
            imported |= {alias.asname or alias.name for alias in node.names if alias.name in ("environ", "getenv")}
    methods = {item for node in ast.walk(tree) if isinstance(node, ast.ClassDef) for item in node.body}
    outer = {*(tree.body), *methods}
    nested = {node for found in defined.values() for node in found if node not in outer}
    roots = cleanup_roots(tree, defined)
    # The run context's own class names the daemon by its variable: it is what every other place takes the daemon from.
    own = {node for found in ast.walk(tree) if isinstance(found, ast.ClassDef) and found.name == "RunContext" for node in ast.walk(found)}
    reached = (node for node in reached_from(roots, defined, methods, nested) if node not in own)
    found_lines = {getattr(node, "lineno", 0) for node in reached if environment_of_its_own(node, frozenset(imported))}
    return sorted(found_lines | docker_paths(tree, own))


# Rule G5 of the Docker step gate (``docker_gate``, rule M4.2 round 7): the one rule of the scan for the phase 2 runners and the shared helpers. Nothing
# starts a process but the gate: no launcher of its own, no ``subprocess``, no ``os.exec*``, ``os.spawn*``, ``os.system``, ``os.popen`` or ``posix_spawn``,
# no ``pty``, no ``asyncio`` subprocess, no ``shell=True``, and none of the environment helpers that the gate replaced. The module's one launcher is its
# import of ``scripts.process.run_command``, which only the gate calls (``docker_gate.launcher_of``); a gate is made for the module itself (``__name__``).
STARTING_MODULES_OF_PYTHON = frozenset({"subprocess", "pty", "multiprocessing", "popen2", "commands"})
OS_STARTS = re.compile(r"exec[lv]p?e?|spawn[lv]p?e?|system|popen|posix_spawnp?|fork|forkpty")
PROCESS_NAMES = frozenset(
    {"Popen", "run_command", "run_bytes", "run_after_ready", "create_subprocess_exec", "create_subprocess_shell", "check_output", "check_call"}
)
REPLACED_HELPERS = frozenset({"docker_env", "local_docker", "local_reader", "command_reader", "on_recorded_daemon"})
# The names of ``subprocess`` that start nothing: the types of a reply and of its faults.
SUBPROCESS_TYPES = frozenset({"CalledProcessError", "CompletedProcess", "TimeoutExpired", "SubprocessError"})
GATE_MAKERS = frozenset({"gate", "other", "start_built"})
# The functions of the file-owner gate (``proven_gate``) that start a process beside the step gate: a runner on that gate takes none of them. Its other ones
# send each command of a run on the step gate through it (``proven_gate._ran``).
PROVEN_STARTS = frozenset({"launch", "recreate"})


def starting_import(node: ast.Import | ast.ImportFrom) -> bool:
    """Whether an import brings in a way to start a process other than the module's one launcher (rule G5)."""
    if isinstance(node, ast.Import):
        return any(alias.name.partition(".")[0] in STARTING_MODULES_OF_PYTHON for alias in node.names)
    module = node.module or ""
    if module == "subprocess" and all(alias.name in SUBPROCESS_TYPES for alias in node.names):
        return False
    if module.partition(".")[0] in STARTING_MODULES_OF_PYTHON or module == "asyncio.subprocess":
        return True
    if module == "scripts.process":
        return any(alias.name in PROCESS_NAMES - {"run_command"} or (alias.name == "run_command" and alias.asname is not None) for alias in node.names)
    if module == "os" and any(OS_STARTS.fullmatch(alias.name) for alias in node.names):
        return True
    if module == "tests.fast.proven_gate" and any(alias.name in PROVEN_STARTS for alias in node.names):
        return True
    return any(alias.name in REPLACED_HELPERS for alias in node.names)


def starting_node(node: ast.AST, aliases: frozenset[str] = frozenset({"os"})) -> bool:
    """Whether a node of the source starts a process, names a way to, or makes a gate for another module (rule G5). ``aliases`` are the names that the
    source binds to ``os`` (``import os as o``), so a start by an alias counts as one by ``os`` (F6 of round 7)."""
    if isinstance(node, (ast.Import, ast.ImportFrom)):
        return starting_import(node)
    if isinstance(node, ast.Name):
        # The launcher is used by name only by the gate; storing to it would swap the launcher that the gate calls.
        return node.id in PROCESS_NAMES and (node.id == "run_command" or not isinstance(node.ctx, ast.Store))
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return node.name == "run_command"
    if isinstance(node, ast.Attribute):
        owner = node.value.id if isinstance(node.value, ast.Name) else node.value.attr if isinstance(node.value, ast.Attribute) else ""
        return (
            node.attr in PROCESS_NAMES
            or node.attr in REPLACED_HELPERS
            or (owner in aliases and OS_STARTS.fullmatch(node.attr) is not None)
            or (isinstance(node.value, ast.Name) and node.value.id in STARTING_MODULES_OF_PYTHON)
            or (node.attr in PROVEN_STARTS and owner in ("proven_gate", "gate"))
        )
    if isinstance(node, ast.Call) and reflected_start(node):
        return True
    if isinstance(node, ast.keyword):
        return node.arg == "shell" and not (isinstance(node.value, ast.Constant) and node.value.value is False)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        if node.func.attr == "Gate":
            # A gate is made by ``docker_gate.gate`` for the module itself, never by its class with a module of the caller's choice.
            return True
        owner = node.func.value.id if isinstance(node.func.value, ast.Name) else ""
        name = node.func.attr
        if owner != "docker_gate" or name not in GATE_MAKERS - {"start_built"}:
            return False
        module_word = node.args[1] if name == "gate" and len(node.args) > 1 else node.args[0] if name == "other" and node.args else None
        return not (isinstance(module_word, ast.Name) and module_word.id == "__name__")
    return False


def os_aliases(tree: ast.AST) -> frozenset[str]:
    """The names that ``tree`` binds to the module ``os``: ``os`` itself and each ``import os as ...``."""
    names = {"os"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {alias.asname for alias in node.names if alias.name == "os" and alias.asname}
    return frozenset(names)


def reflected_start(node: ast.Call) -> bool:
    """Whether a call takes a process start of a module by its name as text: ``getattr(module, "posix_spawn")`` or ``vars(module)["system"]``."""
    named = node.args[1] if isinstance(node.func, ast.Name) and node.func.id == "getattr" and len(node.args) > 1 else None
    if named is None and isinstance(node.func, ast.Subscript) and isinstance(node.func.value, ast.Call):
        inner = node.func.value
        if isinstance(inner.func, ast.Name) and inner.func.id == "vars":
            named = node.func.slice
    if not isinstance(named, ast.Constant) or not isinstance(named.value, str):
        return False
    return OS_STARTS.fullmatch(named.value) is not None or named.value in PROCESS_NAMES


def gate_bypasses(source: str) -> list[int]:
    """The line of each place of ``source`` that starts a process, or can, other than through the Docker step gate (rule G5)."""
    lines = set()
    tree = ast.parse(source)
    aliases = os_aliases(tree)
    for node in ast.walk(tree):
        if starting_node(node, aliases):
            lines.add(getattr(node.value, "lineno", 0) if isinstance(node, ast.keyword) else getattr(node, "lineno", 0))
    return sorted(lines)


# F6 of round 7: the dispatchers that the gate starts (``docker_gate.STARTING_MODULES``) start Docker themselves, with the environment that the gate gave
# them. Each of their Docker starts must be the bound form: the launcher of ``scripts.process`` on the literal program ``docker``, with no daemon option among
# its literal words, and no environment that names or drops a Docker variable (none, or one that the dispatcher passes on from its own process). Any other
# process start (``subprocess``, ``os``, a wrapper, a program of a variable) is flagged.


def dispatcher_bypasses(source: str) -> list[int]:
    """The line of each process start of a dispatcher's ``source`` that is not of the bound form (F6 of round 7): a call of the launcher that is not
    ``bound_docker_start``, the launcher passed on as a value (whose calls the scan cannot see), and every other start that the gate's scan flags. A name that
    the module defines itself (a function of its own called ``check_output``) is no start."""
    tree = ast.parse(source)
    aliases = os_aliases(tree)
    defined = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)}
    called = {id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)}
    lines = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name | ast.Attribute):
            name = node.func.id if isinstance(node.func, ast.Name) else node.func.attr
            if name == "run_command" and not bound_docker_start(node):
                lines.add(node.lineno)
            continue
        if isinstance(node, ast.Name | ast.Attribute) and (node.id if isinstance(node, ast.Name) else node.attr) == "run_command":
            if id(node) not in called:
                lines.add(node.lineno)
            continue
        if isinstance(node, ast.Name) and node.id in defined:
            continue
        if starting_node(node, aliases):
            lines.add(getattr(node.value, "lineno", 0) if isinstance(node, ast.keyword) else getattr(node, "lineno", 0))
    return sorted(lines)


# The dispatchers whose launcher the scan cannot follow, each with its reason (F6 of round 7): the line of each place that passes the launcher on is flagged,
# and only these lines may be (``test_docker_gate_steps.F6ScanForms``).
PASSED_LAUNCHERS = {
    "scripts.stack.capacity_sampler": (
        "the sampler's reads take the launcher as a value, so its tests can give a stand-in; the program is docker as the gate's path resolves it, with the"
        " environment that the gate gave the sampler, and no daemon option among its words"
    ),
}


# The dispatchers that run a call of the start guard, each with its reason: only one line, of exactly a form of ``GUARD_CALLS`` (without
# or with the text for the standard input), may be flagged.
GUARD_CALLS = (
    "run_command(arguments[0], arguments[1:], timeout=seconds, env={})",
    "run_command(arguments[0], arguments[1:], timeout=seconds, env={}, input_text=data)",
)
GUARD_CALLERS = {
    "scripts.stack.host_starter": (
        "it waits for a one-off with a call that the start guard built (compose_guard.docker_call): docker by its whole path, the daemon as its own first"
        " option, from the DOCKER_HOST that the gate gave the starter, and nothing in its environment"
    ),
    "scripts.stack.groups": (
        "its start of a group goes through the start guard, which builds each command (compose_guard): docker by its whole path, the daemon as its own first"
        " option, from the DOCKER_HOST that the gate gave the group command, and nothing in its environment"
    ),
}


def bound_docker_start(node: ast.Call) -> bool:
    """Whether a call of the launcher starts ``docker`` in the bound form: the literal program ``docker``, a list in place that starts with a subcommand and
    holds no daemon option (a list that a parameter holds is not read), and an environment that is none or the dispatcher's own name for it (no literal one,
    which could name or drop a Docker variable)."""
    if not node.args or not isinstance(node.args[0], ast.Constant) or node.args[0].value != "docker":
        return False
    words = node.args[1] if len(node.args) > 1 else None
    if isinstance(words, (ast.List, ast.Tuple)):
        literal = written_words(words.elts)
        if docker_gate.leading_problem(literal) or any(word is not None and docker_gate.daemon_word(word) for word in literal):
            return False
    for keyword in node.keywords:
        if keyword.arg == "env" and not (isinstance(keyword.value, ast.Name) or (isinstance(keyword.value, ast.Constant) and keyword.value.value is None)):
            return False
        if keyword.arg is None or keyword.arg in ("shell", "executable"):
            return False
    return True


PAUSED = "a runner of a paused phase (5 to 7, or the paused joined stack): listed, not changed; its launches keep the round 6 check (check_daemon)"
LATER = "a runner of the phase 3, 4 or Spark slot cards, not of phase 2: listed, not changed; its launches keep the round 6 check (check_daemon)"
NOT_DOCKER = "it starts no Docker: listed, not changed"
UNREACHED = "a phase 2 runner that this round did not reach: listed, not changed, a question for the lead; its launches keep the round 6 check"
# Rule R1: the only list of runners that is written by hand. Each starts a process off the gate, which the scan flags (``test_docker_gate.G5Sources``).
OFF_GATE = {
    "bronze_clinical_lab": PAUSED,
    "bronze_clinical_lab_container": PAUSED,
    "bronze_decode": PAUSED,
    "catalog_proof": PAUSED,
    "commit_guards": NOT_DOCKER + " (git and the commit hooks in the fixture's own repository)",
    "deadline": NOT_DOCKER + " (the probe of a host wait: a shell that prints a value or sleeps)",
    "gold_dimensions": PAUSED,
    "ingestion_check": LATER,
    "ingestion_host": LATER,
    "pinned_images": NOT_DOCKER + " (git in a repository of its own, imported by the paused host runners, whose shipped file lists it keeps)",
    "record_load": LATER,
    "run_record": NOT_DOCKER + " (the timed form of run_command, whose callers are scanned)",
    "secret_sinks": UNREACHED,
    "signal_profile": PAUSED,
    "silver_cases": PAUSED,
    "silver_hypotension": PAUSED,
    "silver_labels": PAUSED,
    "silver_patient_split": PAUSED,
    "silver_reconcile": PAUSED,
    "silver_reconcile_selftest": PAUSED,
    "silver_reconcile_sql_smoke": PAUSED,
    "silver_signals": PAUSED,
    "snapshot_retention": PAUSED,
    "stack_joined": PAUSED,
    "table_checks": PAUSED,
}


def gate_runners(folder: Path = E2E) -> tuple[str, ...]:
    """The modules of ``folder`` on the Docker step gate (rules G5 and R1): each one that ``OFF_GATE`` does not name, so a new module is on it unlisted."""
    return tuple(sorted(path.stem for path in folder.glob("*.py") if path.stem not in OFF_GATE))


# Kept here, beside the scan, so that each test module reads one answer.
GATE_RUNNERS = gate_runners()
