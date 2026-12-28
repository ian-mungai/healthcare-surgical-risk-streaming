"""The gate takes a step only on its own evidence: what it ran, what the engine wrote and the exact resource that the engine named (round 17).

Docker, Nessie and the runners' targets are stand-ins; each program output that the gate reads comes from a real Python process run with the gate's own
options, so the bytes are the ones the process wrote.

Failure modes covered here:

- A public name of the registry (``gate_token``) gave the gate's settlement token to any caller, so a ``contextlib`` callback or a thread settled a gated
  registry with no evidence.
- The gate ran a copy of the caller's command and then issued its proof from the caller's list again, so a list changed while the command ran gave a proof
  of a command that never ran.
- A one-off whose command named another container, another label or a second name launched and settled the registered entry.
- The gate read a command's output after newline conversion: a lone carriage return, or one before the newline, became a whole line, so an owner read
  passed on a reply that was not the expected line.
- A closure that a function called and then gave back was read only with the bindings of its first call, so the program that its later call runs was not
  scanned.
- The shared cleaner took a label-only reply for the registered container, so the reply of another container that carried the same label settled it.
- A health reply cut before its newline counted as healthy; the local Catalog Trino restart and recreate ran beside the gate.
- A check whose verdict read a gate answer's output streams was not found ungated; the tag command's exit 1 with the tag already present issued an owned tag.
"""

from __future__ import annotations

import ast
import contextlib
import inspect
import json
import sys
import tempfile
import threading
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import process
from tests.fast import inherited_workloads, local_secrets, run_minimal, run_registry
from tests.fast import proven_gate as gate
from tests.fast import test_runner_exact_reads as exact_reads
from tests.fast import test_runner_proven_gate as gate_checks
from tests.fast.engine_one_off import OneOffEngine, docker_words
from tests.fast.host_nessie_stand_in import EMPTY, HostNessie
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import engine_resource, inspected

RUN_HEX = "abcd0123"
H1 = "1" * 64
# A program that writes its one argument to standard output as bytes, with no newline conversion of its own.
WRITE = "import sys; sys.stdout.buffer.write(sys.argv[1].encode()); sys.stderr.buffer.write(sys.argv[2].encode())"


def written_by_process(out: str, err: str = "") -> Callable[..., Any]:
    """A stand-in of the gate's ``run_command`` that runs a real Python process which writes ``out`` and ``err``, with the options that the gate gave."""

    def run(_program: str, _args: list[str], **options: Any) -> Any:
        return process.run_command(sys.executable, ["-I", "-c", WRITE, out, err], **options)

    return run


def reply(code: int = 0, out: str = "", err: str = "") -> SimpleNamespace:
    return SimpleNamespace(returncode=code, stdout=out, stderr=err)


def put(name: str) -> list[dict[str, Any]]:
    return [{"type": "PUT", "key": {"elements": [name]}, "content": {"type": "NAMESPACE", "elements": [name]}}]


class Folder(unittest.TestCase):
    def folder(self) -> Path:
        return Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_evidence_")))

    def registry(self, *, gated: bool = True) -> run_registry.Registry:
        return run_registry.Registry(self.folder(), RUN_HEX, gated=gated)

    def record(self, registry: run_registry.Registry, cases: dict[str, tuple[str, ...]]) -> run_minimal.MinimalRecord:
        made = run_minimal.MinimalRecord("f", "s", "r", sources=(), gated=cases)
        made.bind(registry)
        return made

    def container(self, registry: run_registry.Registry, name: str) -> run_registry.Entry:
        return registry.add("container", f"{name}_{RUN_HEX}")


def public_values(module: ModuleType) -> Iterator[tuple[str, object]]:
    """Each public name of ``module`` with its value, and with what it gives back when it is a function of the module that takes no argument."""
    for name, value in sorted(vars(module).items()):
        if name.startswith("_"):
            continue
        yield name, value
        if inspect.isfunction(value) and value.__module__ == module.__name__:
            parameters = inspect.signature(value).parameters.values()
            if all(item.default is not inspect.Parameter.empty or item.kind in (item.VAR_POSITIONAL, item.VAR_KEYWORD) for item in parameters):
                with contextlib.suppress(Exception):
                    yield f"{name}()", value()


def settle_with(registry: run_registry.Registry, entry: run_registry.Entry, candidate: object) -> None:
    """A settlement written beside the gate: with ``candidate`` as its token when the registry still takes one, else with none."""
    confirm: Callable[..., None] = registry.confirm
    if "issuer" in inspect.signature(confirm).parameters:
        confirm(entry, H1, issuer=candidate)
    else:
        confirm(entry, H1)


class TokenStaysInGate(Folder):
    """Item 1: no public name of the gate or the registry gives a caller what settles a gated registry."""

    def attempts(self, registry: run_registry.Registry, entry: run_registry.Entry, candidates: list[tuple[str, object]], route: str) -> list[str]:
        """The names of the public values with which a settlement beside the gate, from a ``contextlib`` callback or a thread, went through."""
        settled: list[str] = []

        def attempt(name: str, candidate: object) -> None:
            with contextlib.suppress(gate.GateRefused):
                settle_with(registry, entry, candidate)
                settled.append(name)

        for name, candidate in candidates:
            if route == "callback":
                with contextlib.ExitStack() as later:
                    later.callback(attempt, name, candidate)
            else:
                worker = threading.Thread(target=attempt, args=(name, candidate))
                worker.start()
                worker.join(10)
                self.assertFalse(worker.is_alive())
        return settled

    def test_a_callback_or_a_thread_with_any_public_value_settles_nothing(self) -> None:
        candidates = [*public_values(gate), *public_values(run_registry)]
        self.assertTrue(candidates)
        for route in ("callback", "thread"):
            registry = self.registry()
            entry = registry.add("branch", f"helper_{RUN_HEX}")
            with self.subTest(route=route):
                self.assertEqual([], self.attempts(registry, entry, candidates, route))
                self.assertFalse(registry.owns(entry))
                restored = run_registry.Registry.load(registry.path)
                self.assertFalse(restored.owns(restored.entries("branch")[0]))

    def test_the_gate_still_settles_a_branch_that_its_read_proved(self) -> None:
        registry = self.registry()
        nessie = HostNessie()
        nessie.commit("main", EMPTY, "seed", put("seed"))
        branch = f"helper_{RUN_HEX}"
        nessie.create_branch(branch, "main")
        nessie.commit(branch, nessie.head(branch), "w", put(branch))
        entry = registry.add("branch", branch)
        proof = gate.held(nessie, registry, gate.Proven(gate.State.CLAIMED, branch, nessie.head(branch)))
        self.assertTrue(gate.own(registry, entry, proof))
        restored = run_registry.Registry.load(registry.path)
        self.assertTrue(restored.owns(restored.entries("branch")[0]))


class CommandSnapshot(Folder):
    """Item 2: the gate runs one immutable copy of the command and issues its proof from that copy."""

    def changed_while_running(self, words: list[str], replacement: list[str], executed: list[tuple[str, ...]]) -> Callable[..., Any]:
        names = OneOffEngine(lambda *_: (0, "", ""))

        def run(program: str, args: list[str], **_options: Any) -> Any:
            if (free := names.name_read(docker_words(program, args)[0])) is not None:
                return free
            executed.append((program, *args))
            words[:] = replacement
            return reply()

        return run

    def test_an_engine_step_proves_the_command_that_ran_not_the_callers_list_after_it(self) -> None:
        registry = self.registry()
        record = self.record(registry, {"first start": ("engine",)})
        words, intended = ["version"], ["compose", "up", "--detach", "nessie"]
        executed: list[tuple[str, ...]] = []
        with mock.patch.object(gate, "run_command", side_effect=self.changed_while_running(words, intended, executed)):
            proof = gate.engine(registry, words, timeout=2)
        self.assertEqual([("docker", "version")], executed)
        self.assertEqual(("version",), proof.words)
        self.assertFalse(record.proved("first start", "control", "e", proof, steps=(gate.engine_step(intended),)))
        self.assertTrue(record.proved("first start", "control", "e", proof, steps=(gate.engine_step(["version"]),)))

    def test_a_one_off_proves_the_command_that_ran_not_the_callers_list_after_it(self) -> None:
        registry = self.registry()
        entry = self.container(registry, "reader")
        registry.volumes_before = frozenset()
        words = ["run", "--rm", "--name", entry.name, "--label", entry.label, "first-image"]
        later = [*words[:-1], "second-image"]
        executed: list[tuple[str, ...]] = []
        with mock.patch.object(gate, "run_command", side_effect=self.changed_while_running(words, later, executed)):
            proof = gate.one_off(registry, entry, words, timeout=2)
        # Round 18: the gate creates the one-off from its own copy of the command.
        self.assertEqual(("docker", "create", *words[2:-1], "first-image"), executed[0])
        self.assertEqual("first-image", proof.words[-1])
        self.assertIsInstance(proof.words, tuple)


class OneOffNamesItsEntry(Folder):
    """Item 3: a one-off runs only under the registered container's own name and the run's label."""

    def launched(self, registry: run_registry.Registry, entry: run_registry.Entry, words: list[str]) -> tuple[bool, int, int]:
        docker = mock.Mock(return_value=(0, ""))
        refused = False
        with (
            mock.patch.object(gate, "run_command", return_value=reply()) as command,
            mock.patch.object(run_registry, "local_docker", return_value=docker),
        ):
            try:
                gate.one_off(registry, entry, words, timeout=2)
            except gate.GateRefused:
                refused = True
        return refused, command.call_count, docker.call_count

    def test_a_command_that_names_another_container_or_label_is_refused_before_anything_runs(self) -> None:
        registry = self.registry()
        entry = self.container(registry, "expected")
        other = self.container(registry, "other")
        foreign = f"{run_registry.COMPOSE_LABEL}=another"
        for label, words in (
            ("another registered name", ["run", "--rm", "--name", other.name, "--label", entry.label, "image"]),
            ("another label", ["run", "--rm", "--name", entry.name, "--label", foreign, "image"]),
            ("a second name after the first", ["run", "--rm", "--name", entry.name, "--label", entry.label, "--name", other.name, "image"]),
            ("a joined second name", ["run", "--rm", "--name", entry.name, "--label", entry.label, f"--name={other.name}", "image"]),
            ("no label", ["run", "--rm", "--name", entry.name, "image"]),
            ("not a removed one-off", ["run", "--name", entry.name, "--label", entry.label, "image"]),
        ):
            with self.subTest(label):
                self.assertEqual((True, 0, 0), self.launched(registry, entry, words))
                self.assertFalse(registry.sent(entry))
                self.assertFalse(registry.owns(entry))

    def test_the_command_of_the_entry_itself_runs_and_settles(self) -> None:
        registry = self.registry()
        entry = self.container(registry, "expected")
        registry.volumes_before = frozenset()
        engine = OneOffEngine(lambda _words, _stdin: (0, "", ""))
        with mock.patch.object(gate, "run_command", engine):
            ran = gate.one_off(registry, entry, ["run", "--rm", "--name", entry.name, "--label", entry.label, "image"], timeout=2)
        # Round 18: the engine's state of that container, read by its ID after it exited 0, settles it.
        self.assertEqual(["container", "ps", "create", "start", "inspect", "rm"], [words[0] for words in engine.sent])
        self.assertTrue(ran.passed)
        self.assertTrue(registry.owns(entry))


class ExactOutput(Folder):
    """Item 4: the gate reads the bytes that the process wrote and takes only the complete expected reply."""

    def test_an_engine_step_gives_both_streams_as_the_process_wrote_them(self) -> None:
        registry = self.registry()
        with mock.patch.object(gate, "run_command", side_effect=written_by_process("healthy\r\n", "warn\r")):
            proof = gate.engine(registry, ["version"], timeout=10)
        self.assertEqual(("healthy\r\n", "warn\r"), (proof.out, proof.err))

    def test_an_owner_read_passes_only_on_its_one_whole_line(self) -> None:
        registry = self.registry()
        record = self.record(registry, {local_secrets.VOLUME_OWNER: ("owner",)})
        registry.volumes_before = frozenset()
        volume, owner = f"warehouse_{RUN_HEX}", "185:185"
        for ending, expected in (("\n", True), ("", False), ("\r", False), ("\r\n", False), ("\nextra\n", False), ("\n\n", False)):
            entry = self.container(registry, f"owner{len(registry.entries('container'))}")
            with self.subTest(ending=ending), mock.patch.object(gate, "run_command", OneOffEngine.wrapping(written_by_process(owner + ending))):
                proof = gate.volume_owner(registry, entry, volume, "image", owner, timeout=10)
                self.assertIs(expected, local_secrets.volume_owner_given(record, proof, volume, owner))


ESCAPED = """def outer():
    head = 'import json\\n# '
    def render():
        return head + 'ads(payload)\\n'
    render()
    head = 'import json\\nx = json.lo'
    {escape}

{use}
"""


class EscapedClosures(unittest.TestCase):
    """Item 5: a closure that is called and then escapes is read with the bindings of each call, its later ones too."""

    def test_a_closure_called_then_given_back_stored_or_passed_is_read_with_its_later_bindings(self) -> None:
        for label, escape, use in (
            ("given back", "return render", "program = outer()()"),
            ("stored", "keep.append(render)", "keep = []\nouter()\nprogram = keep[0]()"),
            ("passed", "later(render)", "def later(function):\n    return function()\nouter()"),
        ):
            with self.subTest(label):
                self.assertTrue(exact_reads.loose_reads(ast.parse(ESCAPED.format(escape=escape, use=use))))

    def test_a_closure_only_called_before_the_rebinding_is_not_read_with_it(self) -> None:
        self.assertEqual([], exact_reads.loose_reads(ast.parse(ESCAPED.format(escape="return 1", use="outer()"))))


class CleanerIdentity(Folder):
    """Item 6a: the shared cleaner proves an entry only when the engine's reply names that exact resource with the run's label."""

    def proved(self, kind: str, requested: str, answered: dict[str, Any]) -> tuple[bool, bool]:
        registry = self.registry()
        entry = registry.add(kind, requested)
        registry.sending(entry)
        seen: list[list[str]] = []

        def docker(words: list[str]) -> tuple[int, str]:
            seen.append(words)
            if words[1:2] != ["inspect"] or words[-1] != requested:
                raise AssertionError(f"the cleaner sent {words}")
            return 0, inspected(answered, words[words.index("--format") + 1])

        proved = run_registry.Cleaner(registry, docker).prove(entry)
        return proved, registry.owns(entry)

    def test_a_reply_of_another_resource_with_the_runs_label_settles_nothing(self) -> None:
        for kind, requested, other in (
            ("container", f"expected_{RUN_HEX}", f"actual_{RUN_HEX}"),
            ("volume", f"expected_{RUN_HEX}", f"actual_{RUN_HEX}"),
            ("network", f"expected_{RUN_HEX}", f"actual_{RUN_HEX}"),
        ):
            label = {run_registry.RUN_LABEL: RUN_HEX}
            with self.subTest(kind=kind):
                self.assertEqual((False, False), self.proved(kind, requested, engine_resource(kind, other, label)))
                self.assertEqual((True, True), self.proved(kind, requested, engine_resource(kind, requested, label)))
                self.assertEqual((False, False), self.proved(kind, requested, engine_resource(kind, requested, {})))


class HealthWhole(Folder):
    """Item 6b: a health reply counts only whole; the local Catalog Trino restart and recreate run through the gate."""

    def nessie_stack(self) -> tuple[ModuleType, Any, run_minimal.MinimalRecord, run_registry.Registry]:
        module = import_runner("stack_nessie")
        registry = self.registry()
        record = self.record(registry, dict(module.GATED_CHECKS))
        root = self.folder()
        stack = module.Stack(module.Local(root, root, f"test_{RUN_HEX}", registry), record)
        stack.registry = registry
        return module, stack, record, registry

    def test_a_nessie_health_reply_counts_only_as_one_whole_line(self) -> None:
        _module, stack, _record, _registry = self.nessie_stack()
        for answer, expected in (("healthy\n", "healthy"), ("healthy", "unreadable"), ("healthy\r\n", "unreadable"), ("healthy\nhealthy\n", "unreadable")):
            with (
                self.subTest(answer=answer),
                mock.patch.object(stack, "container", return_value=H1),
                mock.patch.object(stack, "docker_out", return_value=(0, answer)),
            ):
                self.assertEqual(expected, stack.health("nessie"))

    def test_restarts_with_a_cut_health_reply_fail(self) -> None:
        module, stack, record, _registry = self.nessie_stack()
        before = {"synthetic": "before"}
        with (
            mock.patch.object(stack, "container", return_value=H1),
            mock.patch.object(stack, "docker_out", return_value=(0, "healthy")),
            mock.patch.object(module.time, "sleep"),
            mock.patch.object(module, "RESTART_DEADLINE_SECONDS", 0.05),
            mock.patch.object(gate, "run_command", return_value=reply()),
            mock.patch.object(module, "state_after", return_value=before),
        ):
            module.restarts(stack, HostNessie(), before)
        self.assertEqual([False, False], [item.passed for item in record.observations])

    def catalog(self) -> tuple[ModuleType, Any, run_minimal.MinimalRecord]:
        module = import_runner("catalog_proof")
        registry = self.registry()
        record = self.record(registry, dict(module.GATED_CHECKS))
        root = self.folder()
        stack = module.Stack(module.Local(root, root, f"test_{RUN_HEX}"), record)
        stack.inherited = inherited_workloads.Inherited(f"test_{RUN_HEX}", frozenset())
        stack.own_registry = registry
        return module, stack, record

    def test_a_catalog_health_reply_counts_only_as_one_whole_line(self) -> None:
        _module, stack, _record = self.catalog()
        for answer, expected in (("healthy\n", "healthy"), ("healthy", "unreadable"), ("healthy\r\n", "unreadable")):
            with (
                self.subTest(answer=answer),
                mock.patch.object(stack, "container", return_value=H1),
                mock.patch.object(stack.target, "run", return_value=(0, answer, "")),
            ):
                self.assertEqual(expected, stack.health("trino"))

    @staticmethod
    def restarting(ran: list[list[str]], code: int) -> Callable[..., Any]:
        """The engine of a restart that exits ``code``: the container, of the run's project and its Trino service, starts again later, read by its ID."""
        started = ["2026-12-04T07:00:00Z"]

        def run(program: str, args: list[str], **_options: Any) -> Any:
            words, _ = docker_words(program, args)
            ran.append([program, *args])
            if words[:1] == ["restart"]:
                started.append("2026-12-04T07:00:05Z")
                return reply(code)
            labels = {gate.PROJECT_LABEL: f"test_{RUN_HEX}", gate.SERVICE_LABEL: "trino"}
            return reply(0, json.dumps({"Id": words[-1], "StartedAt": started[-1], "Running": True, "Labels": labels}) + "\n")

        return run

    def test_the_catalog_trino_restart_runs_through_the_gate_and_its_check_takes_the_gates_proof(self) -> None:
        module, stack, record = self.catalog()
        proof = module.Proof.__new__(module.Proof)
        proof.record, proof.stack, proof.registry = record, stack, stack.own_registry
        proof.trino_rows = lambda _catalog: [[1, 1]]
        proof.trino_snapshot = lambda _catalog: 1
        for code, expected in ((0, True), (1, False)):
            ran: list[list[str]] = []
            with (
                self.subTest(code=code),
                mock.patch.object(gate, "run_command", side_effect=self.restarting(ran, code)),
                mock.patch.object(stack.target, "run", side_effect=AssertionError("the restart ran beside the gate")),
                mock.patch.object(stack, "container", return_value=H1),
                mock.patch.object(stack, "wait_healthy", return_value=1.0),
            ):
                proof.restart("synthetic_tag")
                # Round 18: the gate restarts the container by its ID, between two reads of its state.
                self.assertEqual(["docker", "restart", H1], ran[1])
                self.assertIn("restart of Trino", module.GATED_CHECKS)
                self.assertIs(expected, record.observations[-1].passed)

    @staticmethod
    def recreating(ran: list[list[str]]) -> Callable[..., Any]:
        """The engine of a recreate: a new container after the ``up``, of the run's project and its Trino service, with the pin in its environment."""
        made = [H1]

        def run(program: str, args: list[str], **_options: Any) -> Any:
            words, _ = docker_words(program, args)
            ran.append([program, *args])
            if "up" in words:
                made.append("2" * 64)
                return reply()
            if "ps" in words:
                return reply(0, made[-1] + "\n")
            labels = {gate.PROJECT_LABEL: f"test_{RUN_HEX}", gate.SERVICE_LABEL: "trino"}
            return reply(0, json.dumps({"Id": words[-1], "Env": ["TRINO_PINNED_REF=run-tag"], "Labels": labels}) + "\n")

        return run

    def test_the_catalog_trino_recreate_runs_through_the_gate(self) -> None:
        _module, stack, _record = self.catalog()
        ran: list[list[str]] = []
        with (
            mock.patch.object(gate, "run_command", side_effect=self.recreating(ran)),
            mock.patch.object(stack.target, "run", side_effect=AssertionError("the recreate ran beside the gate")),
            mock.patch.object(stack.target, "write_text"),
            mock.patch.object(stack, "wait_healthy", return_value=1.0),
        ):
            seconds = stack.pin_trino("run-tag", str(self.folder() / "pin.env"))
        # Round 18: the listing before and after the recreate and the new container's environment are the gate's reads of its effect.
        self.assertEqual(4, len(ran))
        self.assertEqual(["up", "--detach", "--force-recreate", "--no-deps", "trino"], ran[1][-5:])
        self.assertEqual(1.0, seconds)


GATE_STREAMS = """from tests.fast import proven_gate as gate
def case(record, registry):
    ran = gate.engine(registry, ["version"], timeout=1)
    record.check("engine output", "control", "e", ran.out == "x\\n")
    record.check("engine errors", "control", "e", not ran.err)
    record.check("engine exit", "control", "e", ran.code == 0)
"""


class StreamsAndTags(Folder):
    """Item 6c: a check that reads a gate answer's streams is a gated check; a tag proof comes only after exit 0."""

    def test_a_check_that_reads_a_gate_answers_streams_is_found_ungated(self) -> None:
        found = gate_checks.ungated_answers(ast.parse(GATE_STREAMS), SimpleNamespace(GATED_CHECKS={}), set())  # type: ignore[arg-type]
        self.assertEqual([4, 5, 6], sorted(line for line, _ in found))

    def tagged(self, code: int) -> tuple[bool, bool]:
        registry = self.registry()
        record = self.record(registry, {"tag step": ("tag",)})
        nessie = HostNessie()
        nessie.commit("main", EMPTY, "seed", put("seed"))
        branch = f"source_{RUN_HEX}"
        nessie.create_branch(branch, "main")
        nessie.commit(branch, nessie.head(branch), "w", put(branch))
        source = gate.held(nessie, registry, gate.Proven(gate.State.CLAIMED, branch, nessie.head(branch)))
        merged = gate.merge(nessie, registry, source, "main", "merge", failed=list)
        if not isinstance(merged, gate.Confirmed):
            raise AssertionError("the control merge did not confirm")
        name = f"run-{RUN_HEX}"
        nessie.create_tag(name, merged.head)
        entry = registry.add("tag", name)
        with mock.patch.object(gate, "run_command", return_value=reply(code, err="" if code == 0 else "synthetic failure\n")):
            result = gate.tag_run(nessie, registry, merged, RUN_HEX, self.folder(), nessie_uri="http://nessie.invalid")
        return gate.own(registry, entry, result.tag), record.proved("tag step", "control", "e", result.tag, steps=(gate.tag_step(name),))

    def test_a_failed_tag_command_issues_no_tag_proof_even_with_the_tag_present(self) -> None:
        self.assertEqual((False, False), self.tagged(1))
        self.assertEqual((True, True), self.tagged(0))


if __name__ == "__main__":
    unittest.main()
