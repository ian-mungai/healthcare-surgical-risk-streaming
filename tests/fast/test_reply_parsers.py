"""Lead rules C10 (a) and C11 (e): one strict parser per reply kind, and every check and write decision consumes only what a parser returned.

A source scan of the AIStor step, the Airbyte connection step, the namespace policy check, the k3s status module and the Airbyte host runner (when it is on
this machine). A parser is a function whose name starts with ``parse_``; each one carries its module's ``parser`` decorator, which turns every error of a
parse (``TypeError`` and ``ValueError`` included) into the module's fixed refusal. Outside a parser, reply text (the ``output``, ``stdout``, ``stderr`` or
recorded ``outputs`` of a command, and ``json.loads``) appears only as a direct argument of a parser call; a regular expression or a string method never
touches it, because nothing else holds it. A reply field named as text (``getattr(reply, "stdout")``, ``attrgetter``, a key, ``.get``) counts as a read of
it, and in the setup modules so does a read of a whole object (``vars``, ``__dict__``, ``_asdict``, ``asdict``). The runner's commands (``run`` and
``kubectl``) each name their parser (``parse=``), so a case receives only the parsed result. The Airbyte step's requests (``.request(``) are each passed
whole to a parser. The transport functions that receive the raw reply are named in ``TRANSPORT``; in the setup modules that is the one function that makes
the exchange and returns the raw reply, and it holds no parser call, ``json`` call or regular expression.

Raw reply values are followed too, wherever no attribute names them: what a call's tuple of exit status and text is unpacked into, what the HTTP framing
returns, and a module parameter that holds a command's output. Such a value may only be handed whole to a parser or to the shared validator, wrapped in the
reply's own record (``Result``, ``Reply``), assigned on, or returned by the transport; every other use of it, ``startswith``, ``in``, ``split`` and a
subscript included, is a breach, inside the record's call too, that of the runner's SSH transport included. In the setup modules a parser that reads reply
text (a reply attribute or its name, or a parameter named for text) calls the shared validator or another parser, so the decorator alone never makes a search
of raw text a parse.

Failure modes covered here: a check reads reply text with ``in``, ``startswith``, a regular expression or ``split`` outside a parser; a runner command
returns its text to a case; a parser lets a ``TypeError`` out as itself, so no fixed notice is given; a request's reply is read field by field outside a
parser.
"""

from __future__ import annotations

import ast
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
AISTOR = ROOT / "ansible" / "roles" / "compose_stack" / "library" / "aistor_project_user.py"
CONNECTION = ROOT / "ansible" / "roles" / "airbyte" / "library" / "airbyte_connection.py"
NAMESPACES = ROOT / "ansible" / "roles" / "airbyte" / "library" / "namespace_policies.py"
K3S = ROOT / "ansible" / "roles" / "k3s" / "library" / "k3s_encryption_reading.py"
RUNNER = ROOT / "tests" / "e2e" / "stack_airbyte.py"
# Reply text: the attributes that hold what a command or a service printed. The program's own ``sys.stdout`` and ``sys.stderr`` are not replies.
REPLY_ATTRIBUTES = {"output", "stdout", "stderr", "outputs"}
# The functions that receive the raw reply and hand it on: the runner's SSH call and, in the setup modules, the one function that makes the Airbyte step's
# HTTP exchange and returns the raw status and body, with no parsing inside it (round 16). The AIStor step has none: its runner is Ansible's.
TRANSPORT = {RUNNER: {"Host.run"}, AISTOR: set(), CONNECTION: {"HttpApi.exchange"}, NAMESPACES: set(), K3S: set()}
SETUP = {AISTOR, CONNECTION, NAMESPACES, K3S}
# The shared validator and the one declared text table (module_utils), which take raw replies as the parsers do.
VALIDATORS = {"accepted", "accepted_json", "accepted_xml", "load_json", "parsed_status"}
# The shared HTTP framing (module_utils/http_reply.py) that the connection step calls on the wire's own lines and bytes to show that a reply came whole.
FRAMING = {CONNECTION: {"whole_body"}}
# Calls whose tuple holds the exit status first and then reply text, and calls whose whole value is reply bytes or a reply object.
STATUS_AND_TEXT = {CONNECTION: {"run", "run_command", "exchange"}, AISTOR: {"run_command"}, NAMESPACES: {"run", "run_command"}, RUNNER: {"other"}}
RAW_VALUES = {CONNECTION: {"whole_body", "getresponse", "read", "readline"}}
# A module's parameters that hold a command's output, and the functions that take such a value and hand it on to a parser (their parameters are raw).
RAW_PARAMETERS = {NAMESPACES: {"namespaces", "policies", "applied"}, K3S: {"printed"}}
PASS_THROUGH = {
    NAMESPACES: {"problems": {"namespaces", "policies"}, "applied_change": {"policies", "applied"}},
}
# The records that hold a reply for its parser, and the attributes of a raw value that are no reply text.
WRAPPERS = {"Result", "Reply"}
# The parameter names of a parser that say its argument is a reply's text.
TEXT_PARAMETERS = {"output", "stdout", "stderr", "text"}
STATUS_ATTRIBUTES = {"status", "returncode"}
# The calls that read a whole object at once, so every reply field with it: outside a parser of the setup modules, none may take a reply.
WHOLE_OBJECT_CALLS = {"vars", "_asdict", "asdict"}
# The runner's methods that run a command and so must name the parser of its reply.
COMMANDS = {"run", "kubectl"}


def is_parser_name(name: str) -> bool:
    return name.startswith("parse_")


def call_name(node: ast.AST) -> str:
    if isinstance(node, ast.Call):
        node = node.func
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ""


def reads_reply_text(function: ast.FunctionDef) -> bool:
    if {argument.arg for argument in function.args.args} & TEXT_PARAMETERS:
        return True
    return any(
        (isinstance(node, ast.Attribute) and node.attr in REPLY_ATTRIBUTES)
        or (isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in REPLY_ATTRIBUTES)
        for statement in function.body
        for node in ast.walk(statement)
    )


def calls_a_check(function: ast.FunctionDef) -> bool:
    """Whether the body calls the shared validator or another parser."""
    return any(
        isinstance(node, ast.Call) and (call_name(node) in VALIDATORS or is_parser_name(call_name(node)))
        for statement in function.body
        for node in ast.walk(statement)
    )


class Scope(ast.NodeVisitor):
    """Walks a module and names each place that breaks the rule, with the qualified name of the function it is in."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.stack: list[str] = []
        self.found: list[str] = []
        self.allowed: set[int] = set()

    def where(self) -> str:
        return ".".join(self.stack) or "<module>"

    def inside_parser(self) -> bool:
        return (
            any(is_parser_name(name) for name in self.stack)
            or self.where() in TRANSPORT[self.path]
            or any(".".join(self.stack[: index + 1]) in TRANSPORT[self.path] for index in range(len(self.stack)))
        )

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self.stack.append(node.name)
        self.generic_visit(node)
        self.stack.pop()

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        if is_parser_name(node.name) and not any(call_name(decorator) == "parser" for decorator in node.decorator_list):
            self.found.append(f"{'.'.join([*self.stack, node.name])}: a parser without the module's parser decorator")
        if self.path in SETUP and is_parser_name(node.name) and reads_reply_text(node) and not calls_a_check(node):
            self.found.append(f"{'.'.join([*self.stack, node.name])}: reply text with no call of the validator or another parser")
        self.stack.append(node.name)
        self.generic_visit(node)
        self.stack.pop()

    def in_transport(self) -> bool:
        return any(".".join(self.stack[: index + 1]) in TRANSPORT[self.path] for index in range(len(self.stack)))

    def visit_Call(self, node: ast.Call) -> None:
        name = call_name(node)
        if self.path in SETUP and self.in_transport():
            module = node.func.value.id if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name) else ""
            if is_parser_name(name) or module == "re" or (module == "json" and name in {"loads", "load"}):
                form = f"{module}.{name}" if module in {"json", "re"} else name
                self.found.append(f"{self.where()}: {form} inside the transport, which returns the raw reply")
        if self.path in SETUP and name in WHOLE_OBJECT_CALLS and not self.inside_parser():
            self.found.append(f"{self.where()}: {name} of a whole object outside a parser")
        if is_parser_name(name):
            # Reply text may be handed whole to a parser.
            self.allowed.update(id(argument) for argument in [*node.args, *(keyword.value for keyword in node.keywords)])
            for argument in [*node.args, *(keyword.value for keyword in node.keywords)]:
                if isinstance(argument, ast.Call) and call_name(argument) == "request":
                    self.allowed.add(id(argument))
        if not self.inside_parser():
            if (
                isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "json"
                and node.func.attr in {"loads", "load"}
            ):
                self.found.append(f"{self.where()}: json.{node.func.attr} outside a parser")
            if self.path == CONNECTION and name == "request" and id(node) not in self.allowed:
                self.found.append(f"{self.where()}: a request whose reply is not passed whole to a parser")
            if self.path == RUNNER and name in COMMANDS and isinstance(node.func, ast.Attribute):
                given = {keyword.arg: keyword.value for keyword in node.keywords}
                value = given.get("parse")
                named = value is not None and (is_parser_name(call_name(value)) or (isinstance(value, ast.Name) and value.id == "parse"))
                if not named:
                    self.found.append(f"{self.where()}: {name} without a parser (parse=parse_...)")
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        own_stream = isinstance(node.value, ast.Name) and node.value.id == "sys"
        if node.attr in REPLY_ATTRIBUTES and isinstance(node.ctx, ast.Load) and not own_stream and not self.inside_parser() and id(node) not in self.allowed:
            self.found.append(f"{self.where()}: .{node.attr} read outside a parser")
        if self.path in SETUP and node.attr == "__dict__" and not self.inside_parser():
            self.found.append(f"{self.where()}: __dict__ of a whole object outside a parser")
        self.generic_visit(node)

    def visit_Constant(self, node: ast.Constant) -> None:
        """A reply field named as text (``getattr(reply, "stdout")``, ``attrgetter("output")``, ``record["stderr"]``, ``.get("outputs")``) is a read of
        reply text too: no other use of these names is needed outside a parser."""
        if isinstance(node.value, str) and node.value in REPLY_ATTRIBUTES and not self.inside_parser():
            self.found.append(f"{self.where()}: the reply field {node.value} named outside a parser")


def bindings(node: ast.AST) -> list[tuple[ast.expr, ast.expr]]:
    """The targets and the value of an assignment of any form: plain, annotated or in an expression."""
    if isinstance(node, ast.Assign):
        return [(target, node.value) for target in node.targets]
    if isinstance(node, ast.AnnAssign | ast.NamedExpr) and node.value is not None:
        return [(node.target, node.value)]
    return []


class RawValues:
    """The raw reply values of each function, and every use of one that is not a hand-over to a parser."""

    def __init__(self, path: Path, tree: ast.Module) -> None:
        self.path = path
        self.found: list[str] = []
        self.walk(tree.body, [], set())

    def walk(self, body: list[ast.stmt], stack: list[str], outer: set[str]) -> None:
        for node in body:
            if isinstance(node, ast.ClassDef):
                if node.name not in FRAMING.get(self.path, set()):
                    self.walk(node.body, [*stack, node.name], outer)
            elif isinstance(node, ast.FunctionDef):
                name = node.name
                if is_parser_name(name) or name in FRAMING.get(self.path, set()) or name in VALIDATORS:
                    continue
                self.function(node, [*stack, name], outer)

    def function(self, node: ast.FunctionDef, stack: list[str], outer: set[str]) -> None:
        where = ".".join(stack)
        raw = outer | PASS_THROUGH.get(self.path, {}).get(node.name, set())
        own = [item for item in self.nodes(node)]
        while True:
            grown = raw | {name for item in own for target, value in bindings(item) for name in self.assigned(target, value, raw)}
            if grown == raw:
                break
            raw = grown
        allowed = self.allowed(own, raw, where)
        for item in own:
            if self.is_raw(item, raw) and id(item) not in allowed:
                label = item.id if isinstance(item, ast.Name) else "a module parameter"
                self.found.append(f"{where}: the raw reply value {label} read outside a parser")
            decoded = isinstance(item, ast.Attribute) and item.attr == "decode" and where in TRANSPORT[self.path]
            if isinstance(item, ast.Attribute | ast.Subscript) and self.is_source_call(item.value) and not decoded:
                self.found.append(f"{where}: a part of a raw reply taken outside a parser")
        self.walk([item for item in node.body if isinstance(item, ast.FunctionDef | ast.ClassDef)], stack, raw)

    def nodes(self, node: ast.AST) -> list[ast.AST]:
        """The nodes of a function, without the functions and classes that it defines (each is walked on its own)."""
        found: list[ast.AST] = []
        for child in ast.iter_child_nodes(node):
            if not isinstance(child, ast.FunctionDef | ast.ClassDef):
                found += [child, *self.nodes(child)]
        return found

    def is_source_call(self, node: ast.AST) -> bool:
        if isinstance(node, ast.NamedExpr):
            node = node.value
        return isinstance(node, ast.Call) and call_name(node) in RAW_VALUES.get(self.path, set()) | STATUS_AND_TEXT.get(self.path, set())

    def is_raw(self, node: ast.AST, raw: set[str]) -> bool:
        if isinstance(node, ast.Name):
            return isinstance(node.ctx, ast.Load) and node.id in raw
        if not isinstance(node, ast.Subscript) or not isinstance(node.slice, ast.Constant):
            return False
        holder = node.value.attr if isinstance(node.value, ast.Attribute) else node.value.id if isinstance(node.value, ast.Name) else ""
        return holder == "params" and node.slice.value in RAW_PARAMETERS.get(self.path, set())

    def holds_raw(self, value: ast.AST, raw: set[str]) -> bool:
        """Whether the value is a raw reply, or is built from one other than its status or a parser's result."""
        if isinstance(value, ast.Attribute) and value.attr in STATUS_ATTRIBUTES:
            return False
        if isinstance(value, ast.Call):
            name = call_name(value)
            if name in RAW_VALUES.get(self.path, set()):
                return True
            return isinstance(value.func, ast.Attribute) and name in {"decode", "encode"} and self.holds_raw(value.func.value, raw)
        return self.is_raw(value, raw)

    def assigned(self, target: ast.expr, value: ast.expr, raw: set[str]) -> list[str]:
        """The names that an assignment gives a raw value."""
        if isinstance(value, ast.Call) and call_name(value) in STATUS_AND_TEXT.get(self.path, set()):
            targets = target.elts[1:] if isinstance(target, ast.Tuple) else [target]
        elif isinstance(target, ast.Tuple) and isinstance(value, ast.Tuple):
            targets = [item for item, part in zip(target.elts, value.elts, strict=False) if self.holds_raw(part, raw)]
        elif self.holds_raw(value, raw):
            targets = target.elts if isinstance(target, ast.Tuple) else [target]
        else:
            targets = []
        return [item.id for item in targets if isinstance(item, ast.Name) and item.id != "_"]

    def allowed(self, nodes: list[ast.AST], raw: set[str], where: str) -> set[int]:
        takes = VALIDATORS | FRAMING.get(self.path, set()) | set(PASS_THROUGH.get(self.path, {}))
        found: set[int] = set()
        for node in nodes:
            if isinstance(node, ast.Call):
                name = call_name(node)
                arguments = [*node.args, *(keyword.value for keyword in node.keywords)]
                if name in WRAPPERS and self.path == RUNNER and where in TRANSPORT[RUNNER]:
                    # The runner's SSH transport wraps each stream of the reply whole.
                    found |= {id(argument.value) for argument in arguments if isinstance(argument, ast.Attribute)}
                elif name in WRAPPERS or is_parser_name(name) or name in takes:
                    found |= {id(item.value if isinstance(item, ast.Starred) else item) for item in arguments}
            elif isinstance(node, ast.Attribute) and node.attr in STATUS_ATTRIBUTES:
                found.add(id(node.value))
            elif bound := bindings(node):
                value = bound[0][1]
                values = value.elts if isinstance(value, ast.Tuple) else [value]
                found |= {id(item) for item in values if self.is_raw(item, raw)}
            elif isinstance(node, ast.Return) and node.value is not None and where in TRANSPORT[self.path]:
                values = node.value.elts if isinstance(node.value, ast.Tuple) else [node.value]
                found |= {id(value) for value in values}
        return found


def breaches_of(path: Path, source: str) -> list[str]:
    tree = ast.parse(source)
    scope = Scope(path)
    scope.visit(tree)
    return scope.found + RawValues(path, tree).found


def breaches(path: Path) -> list[str]:
    return breaches_of(path, path.read_text(encoding="utf-8"))


class ReplyParserTest(unittest.TestCase):
    def check(self, path: Path) -> None:
        found = breaches(path)
        self.assertEqual([], found, f"{path.name}: reply text read outside a parser")

    def test_the_aistor_step_reads_every_reply_through_a_parser(self) -> None:
        self.check(AISTOR)

    def test_the_airbyte_connection_step_reads_every_reply_through_a_parser(self) -> None:
        self.check(CONNECTION)

    def test_the_namespace_policy_check_and_the_k3s_status_module_read_every_reply_through_a_parser(self) -> None:
        self.check(NAMESPACES)
        self.check(K3S)

    @unittest.skipUnless(RUNNER.exists(), "the untracked runner is not on this machine")
    def test_the_airbyte_runner_reads_every_reply_through_a_parser(self) -> None:
        self.check(RUNNER)

    def test_control_the_scan_finds_each_kind_of_breach(self) -> None:
        source = """
import json
def parser(function): return function
def parse_ok(text): return json.loads(text)
def parse_bare(text): return text
def check(result, host, api):
    if "x" in result.output: pass
    json.loads(result.stdout)
    parse_ok(result.output)
    host.run(["x"])
    host.run(["x"], parse=parse_ok)
    api.request("GET", "/x")
    parse_ok(api.request("GET", "/x"))
"""
        for path, wanted in (
            (AISTOR, {"check: .output read outside a parser", "check: json.loads outside a parser", "check: .stdout read outside a parser"}),
            (RUNNER, {"check: run without a parser (parse=parse_...)"}),
            (CONNECTION, {"check: a request whose reply is not passed whole to a parser"}),
        ):
            with self.subTest(path.name):
                scope = Scope(path)
                scope.visit(ast.parse(source))
                self.assertTrue(wanted <= set(scope.found), scope.found)
                self.assertIn("parse_bare: a parser without the module's parser decorator", scope.found)
                self.assertNotIn("check: .output read outside a parser", [item for item in scope.found if "parse_ok(result.output)" in item])

    def test_control_the_scan_finds_a_reply_field_read_by_its_name(self) -> None:
        """Round 16: a reply field read by its name (``getattr``, ``attrgetter``, a key, ``.get``) is a read of reply text too."""
        probe = 'def read_reply(reply):\n    return getattr(reply, "stdout").splitlines()\n'
        scope = Scope(RUNNER)
        scope.visit(ast.parse(probe))
        self.assertTrue(scope.found, "Sol's round 16 probe: the scan accepted a reply read outside its parser")
        source = """
import operator
def parser(function): return function
def check(reply, record):
    getattr(reply, "output", "")
    operator.attrgetter("stderr")(reply)
    record["stdout"]
    record.get("outputs")
@parser
def parse_ok(reply):
    return accepted(KIND, getattr(reply, "stdout"))
"""
        for path in (AISTOR, CONNECTION, RUNNER):
            with self.subTest(path.name):
                scope = Scope(path)
                scope.visit(ast.parse(source))
                for field in ("output", "stderr", "stdout", "outputs"):
                    self.assertIn(f"check: the reply field {field} named outside a parser", scope.found)
                self.assertFalse([item for item in scope.found if item.startswith("parse_ok")], scope.found)

    def test_control_the_scan_finds_a_whole_reply_object_read_in_the_setup_modules(self) -> None:
        source = """
import dataclasses
def check(reply):
    vars(reply)
    reply.__dict__
    reply._asdict()
    dataclasses.asdict(reply)
"""
        for path in (AISTOR, CONNECTION):
            with self.subTest(path.name):
                scope = Scope(path)
                scope.visit(ast.parse(source))
                for form in ("vars", "__dict__", "_asdict", "asdict"):
                    self.assertIn(f"check: {form} of a whole object outside a parser", scope.found)

    def test_the_setup_transport_is_one_function_that_parses_nothing(self) -> None:
        """Round 16: in the setup modules only the function that makes the exchange and returns the raw reply is a transport; the read-only wrapper and
        the body reader pass their replies to parsers like every other caller."""
        self.assertEqual({"HttpApi.exchange"}, TRANSPORT[CONNECTION])
        self.assertEqual(set(), TRANSPORT[AISTOR])
        tree = ast.parse(CONNECTION.read_text(encoding="utf-8"))
        defined = {
            f"{node.name}.{item.name}" for node in tree.body if isinstance(node, ast.ClassDef) for item in node.body if isinstance(item, ast.FunctionDef)
        }
        self.assertTrue(TRANSPORT[CONNECTION] <= defined, "each transport is a function of the module")
        source = """
import json, re
class HttpApi:
    def exchange(self, connection):
        reply = connection.getresponse()
        json.loads(reply.read())
        parse_reply(reply.read())
        re.fullmatch("x", reply.read())
        return reply.status, reply.read()
class Reads:
    def request(self, method, path):
        return self.api.request(method, path)
"""
        scope = Scope(CONNECTION)
        scope.visit(ast.parse(source))
        for form in ("json.loads", "parse_reply", "re.fullmatch"):
            self.assertIn(f"HttpApi.exchange: {form} inside the transport, which returns the raw reply", scope.found)
        self.assertIn("Reads.request: a request whose reply is not passed whole to a parser", scope.found)
        self.assertFalse([item for item in scope.found if "outside a parser" in item and item.startswith("HttpApi.exchange")], scope.found)

    def test_control_the_scan_finds_a_read_of_raw_text_that_no_attribute_names(self) -> None:
        """Round 17 (Sol's M4): output that a call's tuple was unpacked into, and the raw body text inside the transport, are reply text too."""
        source = CONNECTION.read_text(encoding="utf-8")
        self.assertEqual([], breaches_of(CONNECTION, source), "control: the module as it is")
        unpacked, transport = "    if code in TIMED_OUT:", "        return status, text"
        for label, before, planted in (
            ("unpacked kubectl output", unpacked, '    if output.startswith("synthetic"):\n        raise ApiError("synthetic")\n'),
            ("a search in unpacked output", unpacked, '    if "synthetic" in output:\n        raise ApiError("synthetic")\n'),
            ("a split of unpacked output kept under another name", unpacked, '    kept = output\n    kept.split("\\n")\n'),
            ("a subscript of unpacked output", unpacked, "    output[:1]\n"),
            ("a split of output kept by an annotated name", unpacked, "    kept: str = output\n    kept.split()\n"),
            (
                "a search of the framed body kept in an expression",
                transport,
                "        if (held := whole_body(reply)).startswith(b'x'):\n            raise late\n",
            ),
            ("raw body text in the transport", transport, '        if text.startswith("synthetic"):\n            raise late\n'),
            ("a part of the framed body in the transport", transport, "        whole_body(reply)[:1]\n"),
            ("a length of the raw body in the transport", transport, "        len(text)\n"),
        ):
            with self.subTest(label):
                self.assertEqual(1, source.count(before), "the plant has one place")
                self.assertTrue(breaches_of(CONNECTION, source.replace(before, planted + before, 1)), f"the scan missed {label}")

    def test_control_the_scan_follows_a_module_parameter_that_holds_a_commands_output(self) -> None:
        for path, source in (
            (NAMESPACES, 'def main(module):\n    params = module.params\n    return params["namespaces"].split()\n'),
            (NAMESPACES, 'def problems(namespaces, policies):\n    return "x" in policies\n'),
            (K3S, 'def main(module):\n    return module.params["printed"].splitlines()\n'),
            (K3S, 'def main(module):\n    text = module.params["printed"]\n    return text == ""\n'),
            (AISTOR, "def run(module):\n    status, output, _ = module.run_command([])\n    return len(output)\n"),
        ):
            with self.subTest(path=path.name, source=source):
                self.assertTrue(breaches_of(path, source))
        self.assertEqual([], breaches_of(K3S, 'def main(module):\n    return parsed_status(module.params["printed"])\n'), "control: the validator")

    def test_control_the_scan_finds_text_cut_inside_a_reply_record(self) -> None:
        """Round 17: a record that holds a reply for its parser takes the text whole, never a part of it."""
        source = "def reply(module, arguments):\n    code, output, error = module.run_command(arguments)\n    return Result(code, output.splitlines()[0])\n"
        self.assertEqual(["reply: the raw reply value output read outside a parser"], breaches_of(AISTOR, source))
        self.assertEqual([], breaches_of(AISTOR, source.replace("output.splitlines()[0]", "output")), "control: the whole text")
        transport = 'class Host:\n    def run(self):\n        result = docker_gate.other("ssh")\n        Reply(result.returncode, result.stdout)\n'
        self.assertEqual([], [item for item in breaches_of(RUNNER, transport) if "raw reply" in item], "control: the runner's transport")
        changed = transport.replace("result.stdout", 'result.stdout.replace("a", "b")')
        self.assertTrue([item for item in breaches_of(RUNNER, changed) if "raw reply" in item], "the transport changes no text")
        other = transport.replace("def run(self)", "def read(self)")
        self.assertTrue([item for item in breaches_of(RUNNER, other) if "raw reply" in item], "no other function of the runner")

    def test_control_the_scan_finds_a_parser_that_reads_reply_text_and_validates_nothing(self) -> None:
        """Round 17: the parser decorator alone made a search of raw text look like a parse."""
        wanted = ["parse_reply_text: reply text with no call of the validator or another parser"]
        for label, parameter, body in (
            ("a search of the reply's text", "result", 'return "NoSuchBucket" in result.output'),
            ("a field read by its name", "result", 'return getattr(result, "stdout") == ""'),
            ("a text that is the parameter", "text", 'return text.startswith("synthetic")'),
            ("an output that is the parameter", "output", "return len(output)"),
        ):
            for path in (AISTOR, CONNECTION, NAMESPACES, K3S):
                with self.subTest(label, path=path.name):
                    source = f"@parser\ndef parse_reply_text({parameter}):\n    {body}\n"
                    self.assertEqual(wanted, breaches_of(path, source))
        for body in ("return accepted_json(KIND, result.output)", "return parse_other(result.output)"):
            with self.subTest(control=body):
                self.assertEqual([], breaches_of(AISTOR, f"@parser\ndef parse_reply_text(result):\n    {body}\n"))


if __name__ == "__main__":
    unittest.main()
