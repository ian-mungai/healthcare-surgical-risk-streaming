"""No sealed runner saves or prints what a job printed, how long it was or what an exception said, and each reads a job's reply in a closed form only.

A sealed runner is one whose jobs read held-out data, or could: nothing that changes with a test-set patient may leave a job or reach a record. The check reads
the syntax of the runner. The programs that a runner starts in containers are texts in it and are not read here. The runners stay untracked, so each test skips
when the runner is not on this machine.

Failure modes covered here:

- A runner put a job's standard output or standard error, or its length in bytes, into its log or an observation, so a count that the job printed was saved.
- A runner put the message of an exception into a record, the log or the output, and a message can hold a value of the data.
- A runner read a job's reply as any JSON object, so a field that nobody asked for crossed from the job.
- An exception that no handler took ended the runner with a traceback that printed its message.
- A sealed runner put a text into its log, an attachment, a limit, a command, a fact or its cleanup that the shared save cannot prove, so the save withholds
  the run, or a runner proved as written a text that its source does not write.
"""

from __future__ import annotations

import ast
import unittest
from collections.abc import Iterator

from tests.e2e.run_record import ROOT
from tests.fast import run_data
from tests.fast.outcome_accept import untyped_sinks
from tests.fast.test_pilot_runners import PILOTS

SEALED: tuple[str, ...] = ()
PRESENT = tuple(name for name in SEALED if (ROOT / "tests" / "e2e" / f"{name}.py").is_file())
STREAMS = frozenset({"out", "err", "stdout", "stderr", "output", "out_f", "out_k", "out_r", "err_r", "again_err", "plant_err"})
TEXT_CALLS = frozenset({"str", "repr", "format", "len", "fsencode"})
FREE_READERS = frozenset({"result_of", "stand_in_result", "decoder_result"})
# The runner's own refusals of the host's checkout and settings: their text is fixed words with the names of files and settings, never a value of a job or of
# the data, and the host record tests read it on the error output. A handler may print it only when it catches nothing else.
OWN_REFUSALS = frozenset({"HostCheckoutError", "host_mode.HostSettingError"})


def stream_of(node: ast.AST) -> str | None:
    """The name of the job's stream that ``node`` is, or a slice, an end or a joining of it."""
    if isinstance(node, ast.Name) and node.id in STREAMS:
        return node.id
    if isinstance(node, ast.Attribute) and node.attr in ("stdout", "stderr"):
        return node.attr
    if isinstance(node, ast.Subscript):
        return stream_of(node.value)
    if isinstance(node, ast.BinOp):
        return stream_of(node.left) or stream_of(node.right)
    if isinstance(node, ast.BoolOp | ast.IfExp):
        parts = node.values if isinstance(node, ast.BoolOp) else [node.body, node.orelse]
        return next((found for part in parts if (found := stream_of(part))), None)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in ("strip", "rstrip", "lstrip", "decode"):
        return stream_of(node.func.value)
    return None


def called(node: ast.Call) -> str:
    return node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")


def stream_texts(tree: ast.AST) -> Iterator[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.FormattedValue) and (found := stream_of(node.value)):
            yield f"line {node.value.lineno}: the stream {found} is put into a text"
        if isinstance(node, ast.Call) and called(node) in TEXT_CALLS:
            for argument in node.args:
                if found := stream_of(argument):
                    yield f"line {node.lineno}: {called(node)}() of the stream {found}"


def uses_of(node: ast.AST, name: str) -> Iterator[ast.expr]:
    """Each place under ``node`` where the exception ``name`` becomes text: formatted, given to ``str`` or ``repr``, or its arguments or message read."""
    for child in ast.walk(node):
        direct: list[ast.expr] = []
        if isinstance(child, ast.FormattedValue):
            direct = [child.value]
        elif isinstance(child, ast.Call) and called(child) in ("str", "repr", "format"):
            direct = list(child.args)
        elif isinstance(child, ast.Attribute) and child.attr in ("args", "msg", "message", "strerror", "output", "stdout", "stderr", "desc"):
            direct = [child.value]
        yield from (value for value in direct if isinstance(value, ast.Name) and value.id == name)


def own_refusal_only(handler: ast.ExceptHandler) -> bool:
    kinds = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    return all(kind is not None and ast.unparse(kind) in OWN_REFUSALS for kind in kinds)


def exception_texts(tree: ast.AST) -> Iterator[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.ExceptHandler) and node.name and not own_refusal_only(node):
            for statement in node.body:
                for found in uses_of(statement, node.name):
                    yield f"line {found.lineno}: the message of the exception {node.name} becomes text"
        if isinstance(node, ast.FunctionDef):
            for argument in node.args.args:
                if argument.annotation is not None and ast.unparse(argument.annotation).split(" |")[0] in ("Exception", "BaseException"):
                    for found in uses_of(node, argument.arg):
                        yield f"line {found.lineno}: the message of the exception {argument.arg} becomes text"


def free_readers(tree: ast.AST) -> Iterator[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name in FREE_READERS and len(node.args.args) < 2:
            yield f"line {node.lineno}: {node.name} reads any JSON object as a reply"


def unsealed_exit(tree: ast.Module) -> Iterator[str]:
    guards = [node for node in tree.body if isinstance(node, ast.If) and ast.unparse(node.test) == "__name__ == '__main__'"]
    for node in guards:
        if [ast.unparse(item) for item in node.body] != ["sys.exit(sealed_exit(main, final=True))"]:
            yield f"line {node.lineno}: the runner does not end through sealed_exit with the signals held to the exit"


def problems(source: str) -> list[str]:
    tree = ast.parse(source)
    return sorted({*stream_texts(tree), *exception_texts(tree), *free_readers(tree), *unsealed_exit(tree)})


class PlantedForms(unittest.TestCase):
    def test_each_forbidden_form_is_found(self) -> None:
        for planted in (
            'log.append(f"exit {code}\\n{out}{err}")',
            "log.append(f\"{err[-300:] if code else ''}\")",
            'note = f"{len(err)} bytes"',
            "size = len(os.fsencode(out))",
            'text = f"owner {seen.stdout.strip()}"',
            'try:\n    pass\nexcept ValueError as error:\n    record.expect("a", "b", "c", f"stopped: {error}", False)',
            "try:\n    pass\nexcept ValueError as error:\n    blocked = str(error)",
            "try:\n    pass\nexcept ValueError as error:\n    sys.stderr.write(error.args[0])",
            'def tell(error: BaseException) -> str:\n    return f"{error}"',
            "def result_of(output):\n    return {}",
            "def stand_in_result(path):\n    return {}",
            'try:\n    pass\nexcept (HostCheckoutError, ValueError) as error:\n    sys.stderr.write(f"{error}")',
            "if __name__ == '__main__':\n    sys.exit(main())",
            "if __name__ == '__main__':\n    sys.exit(sealed_exit(main))",
        ):
            with self.subTest(planted=planted):
                self.assertTrue(problems(planted))

    def test_the_allowed_forms_are_not_found(self) -> None:
        allowed = (
            "ids = out.split()\ncount = len(found)\n"
            "try:\n    pass\nexcept ValueError as error:\n    note = sealed_observed(error=error)\n    kind = type(error).__name__\n"
            "if __name__ == '__main__':\n    sys.exit(sealed_exit(main, final=True))\n"
            "try:\n    pass\nexcept (host_mode.HostSettingError, HostCheckoutError) as error:\n    problem = str(error)\n"
            "def stand_in_result(path, schema):\n    return None\n"
        )
        self.assertEqual([], problems(allowed))


# Every runner that can be sealed: those of the table whose class is sealed.
# The sealed runners of the older record form; those of the minimal form, the Bronze clinical run that its full scope seals too, are held by the source rules
# of tests/fast/test_pilot_runners.py.
CAN_BE_SEALED = tuple(sorted(name for name, policy in run_data.CLASSES.items() if policy.output == run_data.SEALED and name not in PILOTS))


class PlantedProofs(unittest.TestCase):
    def test_each_unproved_text_of_a_saved_slot_is_found(self) -> None:
        for planted in (
            'self.log.append(f"== {words}")',
            "log.append(output[-3000:])",
            'record.limits = ["local Docker"]',
            'record.limits.insert(0, "local mode")',
            'record.cleanup = "; ".join(cleanup)',
            'cleanup.append("the project is removed")',
            'self.record.commands.append(f"docker {name} ...")',
            'record.environment = {"target": "local Docker"}',
            'record.environment["stalls"] = str(len(stalls))',
            "record.environment.update({key: str(value) for key, value in run.facts.items()})",
            'save_run(record, log, {"notes.json": lambda: json.dumps(notes)})',
            'save_run(record, log, {"run.py.txt": Path(__file__).read_text})',
            'run_data.written(f"{count} rows")',
            "run_data.written(name)",
            'run_data.written({"rows": count})',
            "run_data.named(template, name)",
            'record.expect("a case", run_data.written("a step"), run_data.written("it holds"), sealed_observed({"held": True}), True)',
            'self.record.expect(run_data.written("a case"), step, run_data.written("it holds"), sealed_observed({"held": True}), True)',
            'expect(run_data.written("a case"), run_data.written("a step"), f"{count} rows", sealed_observed({"held": True}), True)',
            "def check(label):\n    record.expect(label, written_step(), E, sealed_observed({}), True)",
            'def check(label):\n    record.expect(label, run_data.written("s"), run_data.written("e"), sealed_observed({}), True)\ncheck(f"{name}")',
            'record = Record(feature="a run", slug="silver_cases", rerun=run_data.written("none"))',
            'record = Record(run_data.written("a run"), "silver_cases", f"run {path}")',
            'record.environment["compose_project"] = run_data.named("{}", project)',
            'record.environment[key] = run_data.written("local")',
            'record.environment.update({"label": run_data.written("local")})',
            'self.facts.update({key: run_data.written("local")})',
            'save_run(record, log, {"notes.json": lambda: run_data.document(record.environment)})',
            "attachments = {name: lambda: run_data.document(record.environment)}",
            'run_data.document({"stalls": run_data.written("none")})',
            "run_data.document({key: True})",
            "sealed_observed({name: True})",
            "sealed_observed(exits={name: 1})",
            "sealed_observed(confirmed={name: item})",
            'run_data.made(result["branch"])',
            "run_data.made(branch)",
            'run_data.made(f"{branch}")',
            "run_data.made(str(reply))",
            'run_data.made(f"run-{reply}")',
            'run_data.made(reply + "_trunk")',
            'run_data.made(run_data.written("run-"), str(reply))',
            'run_data.made(run_data.written("run-"), reply["branch"])',
            'run_data.made(run_data.written("run-"), f"{reply}")',
            "run_data.made(prefix, suffix)",
            "run_data.one_of(base, reply)",
        ):
            with self.subTest(planted=planted):
                self.assertTrue(untyped_sinks(planted))

    def test_the_proven_forms_are_not_found(self) -> None:
        allowed = (
            'log: list[str] = []\nlog.append(sealed_observed(words=["docker"]))\n'
            'record.limits = run_data.written(["local Docker", f"a step has {JOB_SECONDS} seconds"])\n'
            'record.cleanup = run_data.joined(cleanup)\ncleanup.append(run_data.named("kept: {}", kept))\n'
            'record.environment.update(run.facts)\nrecord.environment.update(sealed_observed({"stalled": stalled}).facts)\n'
            'record.environment = run_data.written({"target": "host" if HOST else "local"})\n'
            'record.environment[run_data.written("scope")] = run_data.written("full" if full else "development")\n'
            'attachments = {run_data.written("notes.json"): lambda: run_data.formed(notes, NOTES)}\n'
            'attachments = {run_data.written("run.py.txt"): lambda: run_data.source_text(Path(__file__))}\n'
            'def check(label):\n    record.expect(label, run_data.written("s"), run_data.written("e"), sealed_observed({}), True)\n'
            'check(run_data.written("a case"))\ncheck(run_data.named("planted: {}", kept))\n'
            'record = Record(feature=run_data.written("a run"), slug="silver_cases", rerun=run_data.written("none"))\n'
            'record.environment[run_data.written("project")] = run_data.named("{}", project)\n'
            'self.facts.update(run_data.written({"label_hash": ""}))\n'
            'self.facts.update(sealed_observed(confirmed={**{name: item for name, item in held.items()}, **{"merged_hash": merged}}).facts)\n'
            'save_run(record, log, {run_data.written("notes.json"): lambda: run_data.document(record.environment)})\n'
            'run_data.document({run_data.written("stalls"): True})\n'
            'sealed_observed({"stalled": stalled}, exits={"plant": code}, confirmed={"merged_hash": merged})\n'
            'tag = run_data.made(run_data.written("run-"), prefix)\n'
            'trunk = run_data.made(self.prefix, run_data.written("_"), run_data.one_of(base, BRANCH_BASES))\n'
            'name = run_data.made(run_data.written("p6-"), run_data.run_token(3), run_data.written("_c"), self.numbers.next())\n'
        )
        self.assertEqual([], untyped_sinks(allowed))

    @unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
    def test_no_runner_that_can_be_sealed_puts_an_unproved_text_into_a_saved_slot(self) -> None:
        present = [name for name in CAN_BE_SEALED if (ROOT / "tests" / "e2e" / f"{name}.py").is_file()]
        found = {name: hits for name in present if (hits := untyped_sinks((ROOT / "tests" / "e2e" / f"{name}.py").read_text()))}
        self.assertEqual({}, found)


SAVES = frozenset({"save_run", "save_run_folder"})


def own_scans(source: str, name: str) -> list[str]:
    """Each save of a runner that gives a scan of its own: the shared save scans every run of the table, so no runner filters its own output. A runner that
    saves no run through the shared save is found too."""
    tree = ast.parse(source)
    found = []
    saved = False
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        closes = called(node) in ("close", "close_after") and isinstance(node.func, ast.Attribute) and ast.unparse(node.func.value).endswith("record")
        saved = saved or called(node) in SAVES or closes
        if called(node) in SAVES and any(keyword.arg == "scan" for keyword in node.keywords):
            found.append(f"line {node.lineno}: {called(node)} gives a scan of its own")
    if not saved:
        found.append(f"{name} saves no run through the shared save")
    return found


class PlantedSaves(unittest.TestCase):
    def test_a_save_with_a_scan_of_its_own_or_no_shared_save_is_found(self) -> None:
        for planted in ("save_run(record, log, {}, scan=scan)", "save_run_folder(record, log, p, scan=scan)", "print(1)"):
            with self.subTest(planted=planted):
                self.assertTrue(own_scans(planted, "planted"))
        self.assertEqual([], own_scans("save_run(record, log, {})\nstream.close()", "planted"))
        self.assertEqual([], own_scans("record.close(log)", "planted"))


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class SealedRunners(unittest.TestCase):
    def test_the_shared_save_scans_every_sealed_runner_and_no_runner_gives_a_scan_of_its_own(self) -> None:
        self.assertEqual([], [name for name in PRESENT if not run_data.CLASSES[name].scanned])
        sources = {name: (ROOT / "tests" / "e2e" / f"{name}.py").read_text() for name in PRESENT}
        self.assertEqual({}, {name: hits for name, source in sources.items() if (hits := own_scans(source, name))})

    def test_the_replay_runner_ends_through_the_sealed_exit_when_it_is_started_on_its_own(self) -> None:
        path = ROOT / "tests" / "e2e" / "stack_replay.py"
        if not path.is_file():
            self.skipTest("the temporary runners are not in this checkout")
        self.assertEqual([], list(unsealed_exit(ast.parse(path.read_text()))))

    def test_no_sealed_runner_saves_or_prints_a_stream_or_an_exception_message_or_reads_a_free_reply(self) -> None:
        found = {name: hits for name in PRESENT if (hits := problems((ROOT / "tests" / "e2e" / f"{name}.py").read_text()))}
        self.assertEqual({}, found)


if __name__ == "__main__":
    unittest.main()
