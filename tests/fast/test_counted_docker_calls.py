"""Every Docker process that a run starts goes through ``admitted_launch.counted``, in ``image_tag``, ``run_registry`` and ``admitted_launch`` (round 5 of
built images, ``admitted_launch`` failure mode 25).

Round 4 counted the build and the cleanup's settling reads as launches of the run registry's ledger, and left every other Docker process of the run outside
it: the removal loop's reads, the free-name check, a typed one-off's Compose model read. A survivor of one of those left no pending launch, so the cleanup
read clean while a client of the run still ran. This source check fails on a call of a reader, an executor or a command that no counted launch holds.

The rules, in the order that the code is read:

1. A *Docker call* is a call of a callable that reaches Docker: a name that is a parameter of the function (``read``, ``docker``, ``execute``, ``send``,
   ``build``, ``before``, ``step``, ...), ``run_command``, or a *helper*, a function of the same files that runs such a call outside a counted launch itself
   (``name_free``, ``read_model``, ...), so that its callers answer for it.
2. A Docker call is counted when it stands in a lambda, or in a function, that is an argument of a call of ``counted``, ``reading`` or one of the launch
   functions (``launch``, ``launch_up``, ...), or that such a call is given by its name (``before=checked``): the counter runs it. A call in an argument as it
   is runs before the counter does, so it is not counted.
3. The cleaner reaches Docker only through ``self.read`` and ``self.docker``, which ``Cleaner.__init__`` binds to ``self.counted(...)`` and nothing else
   binds; a helper that is given one of them is counted.
4. The body of a function that is itself a counted launch (``counted``, ``reading``) and of an adapter that builds a command or a reader and holds no process
   of its own (``TwoStreams``, ``replies_apart``, ``local_docker``, ``local_reader``, ``command_reader``) is not checked. A helper is checked at each call of
   it; a helper that no function of these files calls is listed in ``PUBLIC_HELPERS``, which a runner or the cleanup calls with its own reader.
5. The legacy marks of the runners that are not on the ledger yet (``dispatched``) are the one listed exception, with the reason.
"""

from __future__ import annotations

import ast
import tempfile
import unittest
from pathlib import Path

FAST = Path(__file__).resolve().parent
SCANNED = ("image_tag", "run_registry", "admitted_launch")
COUNTERS = frozenset({"counted", "reading", "launch", "launch_up", "launch_one_off", "launch_deployed_one_off", "launch_again", "launch_recreate"})
# The names that stand for a command that reaches Docker, when they are a parameter of the function that calls them.
RAW = frozenset({"read", "docker", "execute", "apart", "run", "call", "build", "send", "before", "step", "run_command"})
COUNTED_BINDINGS = frozenset({"self.read", "self.docker"})
COUNTER_BODIES = frozenset({"counted", "reading"})
ADAPTERS = frozenset({"TwoStreams", "replies_apart", "local_docker", "local_reader", "command_reader"})
# The marks of the runners that are not on the ledger yet (design M4 moves the runners one at a time): their ``send`` is one command of the runner's own
# launcher that a thread-local launch holds, with no line in the ledger.
LEGACY = {"dispatched": "the legacy mark of a one-off of a runner that is not on the ledger yet"}
# Helpers that no function of the scanned files calls: each takes the reader of its caller (a runner, the cleanup, a test), and says so here.
PUBLIC_HELPERS = frozenset({"name_free", "present_labels", "pod_free", "names_unused"})


def callee(node: ast.Call) -> str:
    """The name that a call goes to: ``f`` for ``f(...)``, ``g`` for ``x.g(...)``."""
    if isinstance(node.func, ast.Name):
        return node.func.id
    return node.func.attr if isinstance(node.func, ast.Attribute) else ""


def dotted(node: ast.expr) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return f"{dotted(node.value)}.{node.attr}"
    return ""


def parents_of(tree: ast.AST) -> dict[ast.AST, ast.AST]:
    return {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}


Function = ast.FunctionDef | ast.AsyncFunctionDef


def enclosing(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> list[Function]:
    """The functions that hold ``node``, the innermost first."""
    found: list[Function] = []
    while node in parents:
        node = parents[node]
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            found.append(node)
    return found


def parameters(function: Function) -> set[str]:
    arguments = function.args
    return {item.arg for item in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs)}


def counter_arguments(call: ast.Call) -> list[ast.expr]:
    return [*call.args, *(keyword.value for keyword in call.keywords)]


def called_names(argument: ast.expr) -> set[int]:
    """The ``id`` of each name node that stands as the callee of a call inside ``argument`` and runs where it is written: ``checked`` of ``checked()``. Such a
    call runs before the counter that the argument is given to, and gives the counter its answer, not the function. A call inside a lambda is not one of them:
    the lambda is the function that the counter runs."""
    found: set[int] = set()

    def visit(node: ast.AST) -> None:
        if isinstance(node, ast.Lambda):
            return
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            found.add(id(node.func))
        for child in ast.iter_child_nodes(node):
            visit(child)

    visit(argument)
    return found


def given_to_counter(function: Function, parents: dict[ast.AST, ast.AST]) -> bool:
    """Whether a call of a counter, in the scope that defines ``function``, is given its name as, or inside, one of its arguments as a value
    (``before=checked``, ``before=checked if x else None``), never as the callee of a call that runs first (``before=checked()``)."""
    scope = parents.get(function)
    if scope is None:
        return False
    for call in ast.walk(scope):
        if isinstance(call, ast.Call) and callee(call) in COUNTERS:
            for argument in counter_arguments(call):
                eager = called_names(argument)
                if any(isinstance(item, ast.Name) and item.id == function.name and id(item) not in eager for item in ast.walk(argument)):
                    return True
    return False


def inside_counter(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> bool:
    """Rule 2: ``node`` stands in a lambda, or in a function, that is an argument of a call of a counter (or that such a call is given by its name): the counter
    runs it. A call that stands in an argument as it is runs before the counter does, so it is not counted."""
    child, current, deferred = node, node, False
    while current in parents:
        current = parents[current]
        if isinstance(current, ast.Lambda):
            deferred = True
        if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if given_to_counter(current, parents):
                return True
            deferred = True
        if (
            isinstance(current, ast.Call)
            and callee(current) in COUNTERS
            and child is not current.func
            and any(child is each for each in counter_arguments(current))
        ):
            return deferred
        child = current
    return False


def counted_binding(call: ast.Call) -> bool:
    """Rule 3: a helper that is given ``self.read`` or ``self.docker`` runs them, which are counted."""
    return any(dotted(argument) in COUNTED_BINDINGS for argument in call.args)


def reaches_docker(call: ast.Call, parents: dict[ast.AST, ast.AST], helpers: set[str]) -> bool:
    """Rule 1: the call is of a parameter that stands for a command (of its function or of one that holds it), of ``run_command`` or of a helper."""
    taken = set().union(*(parameters(function) & RAW for function in enclosing(call, parents)))
    return (isinstance(call.func, ast.Name) and call.func.id in taken) or callee(call) in helpers or dotted(call.func) in {"run_command", "process.run_command"}


def violations(source: str) -> list[str]:
    """What rules 1 to 5 find in ``source``, each as ``line: text``: a Docker call of a counter's own body that no counted launch holds, a helper that runs
    Docker outside a counted launch and that no counted call reaches, and a binding of ``self.read`` or ``self.docker`` that is not ``self.counted(...)``."""
    tree = ast.parse(source)
    parents = parents_of(tree)
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    # The public helpers are helpers wherever they are defined: ``admitted_launch`` calls ``run_registry.name_free`` with a reader of its own.
    helpers: set[str] = set(PUBLIC_HELPERS)
    found: list[str] = []
    while True:
        direct: list[str] = []
        roots: set[str] = set()
        for call in calls:
            if not reaches_docker(call, parents, helpers) or inside_counter(call, parents) or counted_binding(call):
                continue
            holders = enclosing(call, parents)
            outer = holders[-1].name if holders else ""
            if outer in COUNTER_BODIES or outer in ADAPTERS or outer in LEGACY:
                continue
            if outer in COUNTERS or not outer:
                direct.append(f"{call.lineno}: {callee(call)}(...) is called outside every counted launch")
            else:
                roots.add(outer)
        if roots <= helpers:
            found = direct
            break
        helpers |= roots
    called = {callee(call) for call in calls}
    found += [f"0: {name} runs Docker outside a counted launch and no counted call reaches it" for name in sorted(helpers - called - PUBLIC_HELPERS)]
    for node in ast.walk(tree):
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if dotted(target) in COUNTED_BINDINGS and not (isinstance(node.value, ast.Call) and dotted(node.value.func) == "self.counted"):
                    found.append(f"{node.lineno}: {dotted(target)} is bound to something that is not self.counted(...)")
    return found


class TheScan(unittest.TestCase):
    """The scan finds each form of a Docker call that no counted launch holds, and passes each form that one holds."""

    def test_a_read_outside_any_counter_is_flagged(self) -> None:
        source = (
            "def launch(registry, read, entries, send):\n"
            "    free = name_free(read, 'image', 'x')\n"
            "    return counted(registry, entries, send)\n"
            "def name_free(read, kind, name):\n"
            "    return read([kind])\n"
        )
        self.assertEqual(["2: name_free(...) is called outside every counted launch"], violations(source))

    def test_a_read_that_a_counter_runs_passes(self) -> None:
        by_name = (
            "def launch(registry, read, entries, send):\n"
            "    def checked():\n"
            "        return name_free(read, 'image', 'x')\n"
            "    return counted(registry, entries, send, before=checked)\n"
            "def name_free(read, kind, name):\n"
            "    return read([kind])\n"
        )
        in_a_lambda = (
            "def launch(registry, read, entries, send):\n"
            "    return reading(registry, lambda: name_free(read, 'image', 'x'))\n"
            "def name_free(read, kind, name):\n"
            "    return read([kind])\n"
        )
        conditional = (
            "def launch(registry, read, entries, send, before):\n"
            "    def checked():\n"
            "        before()\n"
            "    return counted(registry, entries, send, before=checked if entries else None)\n"
        )
        for case, source in {"a function given by name": by_name, "a lambda": in_a_lambda, "a name inside an expression": conditional}.items():
            with self.subTest(case):
                self.assertEqual([], violations(source))

    def test_a_send_that_the_launch_function_calls_itself_is_flagged(self) -> None:
        self.assertEqual(["2: send(...) is called outside every counted launch"], violations("def launch(registry, send):\n    return send()\n"))

    def test_a_name_in_a_string_counts_for_nothing(self) -> None:
        source = "def launch(registry, read):\n    note = 'counted(read())'\n    return read(['x'])\n"
        self.assertEqual(["3: read(...) is called outside every counted launch"], violations(source))

    def test_a_call_in_an_argument_runs_before_the_counter_and_is_flagged(self) -> None:
        source = "def launch(registry, read, send):\n    return counted(registry, read(['x']), send)\n"
        self.assertEqual(["2: read(...) is called outside every counted launch"], violations(source))

    def test_a_cleaner_command_is_counted_only_where_the_binding_is(self) -> None:
        good = (
            "class Cleaner:\n"
            "    def __init__(self, docker):\n"
            "        self.read = self.counted(replies_apart(docker))\n"
            "        self.docker = self.counted(docker)\n"
            "    def absent(self, entry):\n"
            "        return name_free(self.read, entry)\n"
            "def name_free(read, entry):\n"
            "    return read([entry])\n"
            "def replies_apart(docker):\n"
            "    return lambda words: docker(words)\n"
        )
        self.assertEqual([], violations(good))
        bad = good.replace("self.docker = self.counted(docker)", "self.docker = docker")
        self.assertEqual(["4: self.docker is bound to something that is not self.counted(...)"], violations(bad))
        raw_reader = good.replace("self.read = self.counted(replies_apart(docker))", "self.read = replies_apart(docker)")
        self.assertEqual(["3: self.read is bound to something that is not self.counted(...)"], violations(raw_reader))

    def test_a_helper_that_no_counted_call_reaches_must_be_listed(self) -> None:
        self.assertEqual(
            ["0: peek runs Docker outside a counted launch and no counted call reaches it"], violations("def peek(read, name):\n    return read([name])\n")
        )
        self.assertEqual([], violations("def name_free(read, name):\n    return read([name])\n"))

    def test_a_command_of_the_launcher_is_counted_only_inside_a_counter(self) -> None:
        self.assertEqual(
            ["0: sweep runs Docker outside a counted launch and no counted call reaches it"],
            violations("def sweep(entry):\n    return run_command('docker', ['rm', entry])\n"),
        )
        self.assertEqual([], violations("def sweep(registry, entry):\n    return reading(registry, lambda: run_command('docker', ['rm', entry]))\n"))

    def test_a_check_that_is_called_where_a_deferred_one_is_expected_is_flagged(self) -> None:
        """Round 6, finding 3: ``before=checked()`` runs the free-name checks, here a call of ``name_free``, before the counter is entered. The name of the
        function stands in the argument, but as a call and not as the function that the counter runs."""
        eager = (
            "def launch(registry, read, entries, send):\n"
            "    def checked():\n"
            "        return name_free(read, 'image', 'x')\n"
            "    return counted(registry, entries, send, before=checked())\n"
            "def name_free(read, kind, name):\n"
            "    return read([kind])\n"
        )
        self.assertEqual(["3: name_free(...) is called outside every counted launch"], violations(eager))
        deferred = eager.replace("before=checked()", "before=checked")
        self.assertEqual([], violations(deferred))
        conditional = eager.replace("before=checked()", "before=checked() if entries else None")
        self.assertEqual(["3: name_free(...) is called outside every counted launch"], violations(conditional))

    def test_a_helper_that_a_counted_function_calls_is_reached(self) -> None:
        source = (
            "def launch_up(registry, read, send):\n"
            "    return launch(registry, read, [], send, before=lambda: admit(read))\n"
            "def admit(read):\n"
            "    return check(read)\n"
            "def check(read):\n"
            "    return read(['x'])\n"
        )
        self.assertEqual([], violations(source))
        uncounted = source.replace("before=lambda: admit(read)", "before=None").replace("return launch(", "admit(read)\n    return launch(")
        self.assertEqual(["2: admit(...) is called outside every counted launch"], violations(uncounted))


class TheSource(unittest.TestCase):
    def test_no_docker_call_of_the_launch_path_is_left_outside_a_counted_launch(self) -> None:
        for name in SCANNED:
            with self.subTest(file=name):
                self.assertEqual([], violations((FAST / f"{name}.py").read_text()))

    def test_an_eager_call_planted_in_the_launch_path_is_found(self) -> None:
        """Round 6, finding 3, on the file itself: the launch's step of free-name checks is called where ``counted`` is given it (``before=checked()``). The
        planted file is read by the same scan as the tracked one."""
        source = (FAST / "admitted_launch.py").read_text()
        given = "before=checked if fresh or before is not None else None"
        self.assertEqual(1, source.count(given), "the call that this test plants in is gone: update the plant")
        with tempfile.TemporaryDirectory(prefix="planted_launch_") as folder:
            planted = Path(folder) / "admitted_launch.py"
            planted.write_text(source.replace(given, given.replace("checked", "checked()", 1)))
            found = violations(planted.read_text())
        self.assertNotEqual([], found, "the scan accepted a free-name check that runs before the counter")
        self.assertTrue(all("is called outside every counted launch" in line for line in found), found)

    def test_only_counted_classifies_the_end_of_a_launch(self) -> None:
        """Round 6, rule 1: the ledger's one outcome is chosen in ``counted``. No wrapper keeps a reply aside and settles on its own: a call that writes a
        launch line, ends one or takes a reply for lost stands in ``counted`` and nowhere else."""
        tree = ast.parse((FAST / "admitted_launch.py").read_text())
        parents = parents_of(tree)
        for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
            if callee(call) in {"launch_sent", "launch_ended", "lost_reply"}:
                holders = [function.name for function in enclosing(call, parents)]
                self.assertIn("counted", holders, f"{callee(call)} is called in {holders} at line {call.lineno}, outside counted")

    def test_the_legacy_exception_is_still_there(self) -> None:
        names = {node.name for node in ast.walk(ast.parse((FAST / "admitted_launch.py").read_text())) if isinstance(node, ast.FunctionDef)}
        for name in LEGACY:
            self.assertIn(name, names, f"{name} is listed as an exception and is gone: remove it from LEGACY")

    def test_each_listed_public_helper_is_there(self) -> None:
        names = {node.name for name in SCANNED for node in ast.walk(ast.parse((FAST / f"{name}.py").read_text())) if isinstance(node, ast.FunctionDef)}
        self.assertEqual(set(), set(PUBLIC_HELPERS) - names, "a helper that is listed in PUBLIC_HELPERS is gone")

    def test_the_cleaner_binds_both_of_its_commands_once(self) -> None:
        tree = ast.parse((FAST / "run_registry.py").read_text())
        targets = [target for node in ast.walk(tree) if isinstance(node, ast.Assign) for target in node.targets]
        targets += [node.target for node in ast.walk(tree) if isinstance(node, ast.AnnAssign)]
        bound = [dotted(target) for target in targets if dotted(target) in COUNTED_BINDINGS]
        self.assertEqual(sorted(COUNTED_BINDINGS), sorted(bound))


if __name__ == "__main__":
    unittest.main()
