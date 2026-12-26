"""Every runner with a mode on the live host takes its machine from the one shared helper (``tests.fast.host_target``) and names it only by its kind.

The runners stay untracked, so each test skips when its runner is not on this machine. No SSH, Docker, Tailscale or cloud call runs here.

Failure modes covered here:

- A runner finds the machine itself, by the Terraform binding and the EC2 name and login, so it checks another machine after a VM deploy.
- A runner takes the words of the existing machine and still sends a command to the EC2 host or as its login.
- A runner ignores a part of the words, or takes them in a mode that reaches no live host.
- An option before the mode word hides the mode, so the command goes to the EC2 host although a variable or a word names another machine.
- A new runner or option finds a machine without the helper's refusals, and no test looks at it.
- The record of a run on the existing machine reads as one of the EC2 host, or holds the machine's name, address or login.
"""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import io
import os
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.infra import vm_deploy
from scripts.infra.host import Connection
from scripts.stack.caddy import load_routes
from tests.fast import host_target
from tests.fast.runner_import import ABSENT, E2E, import_runner, present
from tests.fast.test_host_target import ADDRESS, FINGERPRINT, LOGIN, MACHINE_WORDS, NAME, PRIVATE

MACHINE = host_target.Machine(ADDRESS, vm_deploy.VM_RUN_ID, Connection(LOGIN, Path("/synthetic/pin"), vm_deploy.INVENTORY, vm_deploy.NO_CLOUD))
# Each runner with a mode on the live host and the words of that mode.
MODES: dict[str, list[str]] = {
    "stack_postgres": ["host"],
    "stack_openbao": ["host"],
    "stack_nessie": ["host"],
    "stack_kafka": ["host"],
    "stack_monitoring": ["host"],
    "stack_caddy": ["host", "--public-address", "192.0.2.1", "--answering", ",".join(route.name for route in load_routes())],
    "stack_dagster": ["host"],
    "stack_groups": ["host"],
    "stack_airbyte": [],
    "ingestion_host": [],
}
# The options of each runner that a mode on the live host takes, each with its value, and the other live modes of a runner.
OPTIONS: dict[str, list[list[str]]] = {
    "stack_caddy": [["--stopped", ""], ["--stopped="], ["--name", "n"], ["--expect", "allowed"]],
    "stack_groups": [["--start-and-stop-group", "ingestion"]],
    "ingestion_host": [["--start-and-stop-group", "ingestion"]],
}
OTHER_MODES = {"stack_monitoring": [["volume"]], "stack_dagster": [["host-fresh"], ["host", "schedule"]], "stack_airbyte": [["tailscale_block"]]}
# The names that find or reach the EC2 host, which only the helper uses.
LOOKUPS = frozenset({"host_peer", "ssh_arguments"})
# The runners that still find the EC2 host by themselves, which another change moves to the helper.
WITHOUT_THE_HELPER = frozenset({"catalog_proof", "secret_sinks"})


def live_commands(name: str) -> list[list[str]]:
    """The words of every live mode of the runner, with its options before the mode word, after it and on both sides."""
    mode, needed = MODES[name][:1], MODES[name][1:]
    options = [[*needed, *option] for option in OPTIONS.get(name, [])] or [needed]
    found = [words for option in options for words in ([*mode, *option], [*option, *mode])]
    if needed:
        found += [[*option, *mode, *needed] for option in OPTIONS[name]] + [[f"{needed[0]}={needed[1]}", *needed[2:], *mode]]
    return [words for index, words in enumerate([*found, *OTHER_MODES.get(name, [])]) if words not in found[:index]]


def runners() -> list[str]:
    return [name for name in MODES if present(name)]


@unittest.skipUnless(present("stack_postgres"), ABSENT)
class RunnerTargetTest(unittest.TestCase):
    def setUp(self) -> None:
        self.enterContext(mock.patch.dict("os.environ", {"INGESTION_HOST": "1"}))
        for name in host_target.MACHINE_VARIABLES:
            os.environ.pop(name, None)

    def test_no_runner_finds_or_reaches_the_machine_itself(self) -> None:
        for name in runners():
            with self.subTest(runner=name):
                tree = ast.parse((E2E / f"{name}.py").read_text())
                names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)} | {
                    alias.name for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) for alias in node.names
                }
                self.assertEqual(set(), names & LOOKUPS)
                texts = [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)]
                self.assertEqual([], [text for text in texts if "ubuntu@" in text])
                self.assertEqual(set(), names & {"HostTarget", "Machine"})
                made = {node.func.attr for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)}
                self.assertEqual(set(), made & {"HostTarget", "Machine"}, "only the helper makes a target or a machine")

    def test_every_runner_that_takes_a_live_machine_is_one_of_this_test(self) -> None:
        helped, alone = set(), set()
        for path in E2E.glob("*.py"):
            words = {getattr(node, "id", getattr(node, "attr", "")) for node in ast.walk(ast.parse(path.read_text()))}
            helped |= {path.stem} if "host_target" in words else set()
            alone |= {path.stem} if words & LOOKUPS else set()
        self.assertEqual(set(runners()), helped)
        self.assertLessEqual(alone, WITHOUT_THE_HELPER)

    def main(self, module: ModuleType, name: str, words: list[str]) -> tuple[int, str]:
        errors = io.StringIO()
        with mock.patch("sys.argv", [name, *words]), contextlib.redirect_stderr(errors), contextlib.redirect_stdout(errors):
            try:
                return module.main(), errors.getvalue()
            except SystemExit as stop:
                return int(stop.code or 0), errors.getvalue()

    def test_a_part_of_the_words_or_both_targets_start_no_run_wherever_the_words_stand(self) -> None:
        for name in runners():
            module = import_runner(name)
            for words, text in ((MACHINE_WORDS[:4], host_target.PARTLY_NAMED), (["--ec2", *MACHINE_WORDS], host_target.BOTH_NAMED)):
                for command in live_commands(name):
                    for placed in ([*command, *words], [*words, *command]):
                        with self.subTest(runner=name, command=command, first=placed[0]), self.no_run(module):
                            self.assertEqual((2, text), self.main(module, name, placed))

    def test_a_machine_that_a_variable_names_starts_no_run_wherever_the_mode_stands(self) -> None:
        for name in runners():
            module = import_runner(name)
            for variable in host_target.MACHINE_VARIABLES:
                for command in live_commands(name):
                    for words in ([], ["--ec2"], MACHINE_WORDS):
                        with (
                            self.subTest(runner=name, variable=variable, command=command, words=len(words)),
                            mock.patch.dict("os.environ", {variable: NAME}),
                            self.no_run(module),
                        ):
                            self.assertEqual((2, host_target.NAMED_BY_VARIABLE), self.main(module, name, [*command, *words]))

    @unittest.skipUnless(present("stack_caddy"), ABSENT)
    def test_a_short_form_of_a_word_that_names_the_machine_is_refused_and_not_repeated(self) -> None:
        module = import_runner("stack_caddy")
        for words in (["--addr", NAME], [f"--addr={NAME}"], ["--us", LOGIN]):
            for command in live_commands("stack_caddy"):
                with self.subTest(words=words, command=command), self.no_run(module):
                    code, text = self.main(module, "stack_caddy", [*words, *command])
                    self.assertEqual(2, code)
                    for value in (NAME, LOGIN):
                        self.assertNotIn(value, text)

    def test_a_local_mode_takes_no_machine(self) -> None:
        for name in runners():
            if not MODES[name]:
                continue
            module = import_runner(name)
            with self.subTest(runner=name), self.no_run(module):
                # The groups runner names its local mode with no word.
                code, text = self.main(module, name, [*([] if name == "stack_groups" else ["local"]), *MACHINE_WORDS])
                self.assertEqual(host_target.NO_LIVE_MODE, text)
                self.assertEqual(2, code)
                for value in (LOGIN, FINGERPRINT):
                    self.assertNotIn(value, text)

    @unittest.skipUnless(present("stack_caddy"), ABSENT)
    def test_a_connection_mode_of_caddy_repeats_no_login_that_it_does_not_take(self) -> None:
        module = import_runner("stack_caddy")
        with self.no_run(module):
            for words in (["reach", *MACHINE_WORDS], [*MACHINE_WORDS, "--stopped", "airbyte", "outsider"]):
                with self.subTest(first=words[0]):
                    code, text = self.main(module, "stack_caddy", words)
                    self.assertEqual(2, code)
                    for value in (LOGIN, FINGERPRINT):
                        self.assertNotIn(value, text)

    @contextlib.contextmanager
    def no_run(self, module: ModuleType) -> Any:
        started = mock.Mock(side_effect=AssertionError("a run was started"))
        with contextlib.ExitStack() as patches:
            if hasattr(module, "run_minimal"):
                patches.enter_context(mock.patch.object(module.run_minimal, "MinimalRun", started))
            if hasattr(module, "airbyte_run"):
                patches.enter_context(mock.patch.object(module, "airbyte_run", started))
            yield

    def test_every_command_goes_to_the_named_machine_as_its_login_with_the_pinned_key(self) -> None:
        uses: dict[str, Callable[[Any], object]] = {
            "stack_postgres": lambda remote: remote.run(["true"]),
            "stack_nessie": lambda remote: remote.run(["true"]),
            "stack_kafka": lambda remote: remote.run(["true"]),
            "stack_monitoring": lambda remote: (remote.run(["true"]), remote.http(3100, "GET", "/ready")),
            "stack_openbao": lambda remote: (remote.run(["true"]), remote.http("GET", "sys/health", None, None)),
            "stack_caddy": lambda remote: remote.split(["true"], timeout=5),
            "stack_dagster": lambda remote: remote.run(["true"]),
            "stack_groups": lambda remote: (remote.run(["true"]), remote.streams(["true"])),
        }
        for name, use in uses.items():
            if not present(name):
                continue
            module = import_runner(name)
            with self.subTest(runner=name):
                remote = (module.GroupRemote if name == "stack_groups" else module.Remote)(MACHINE)
                modules = [module] if name != "stack_groups" else [module, import_runner("stack_dagster")]
                found: list[tuple[str, list[str]]] = []
                with contextlib.ExitStack() as patches:
                    for each in modules:
                        patches.enter_context(mock.patch.object(each, "run_command", self.keeper(found), create=True))
                    use(remote)
                self.reached(found)

    @staticmethod
    def keeper(found: list[tuple[str, list[str]]]) -> Callable[..., SimpleNamespace]:
        def launch(program: str, words: list[str], **_: Any) -> SimpleNamespace:
            found.append((program, list(words)))
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        return launch

    def reached(self, found: list[tuple[str, list[str]]]) -> None:
        self.assertTrue(found)
        for program, words in found:
            self.assertEqual("ssh", program)
            self.assertEqual(MACHINE.ssh_words(), words[: len(MACHINE.ssh_words())])

    @unittest.skipUnless(present("stack_airbyte"), ABSENT)
    def test_the_airbyte_runner_reaches_the_named_machine_and_hides_its_address(self) -> None:
        module = import_runner("stack_airbyte")
        record = SimpleNamespace(commands=[])
        host = module.Host(record, [], MACHINE)
        found: list[tuple[str, list[str]]] = []
        with mock.patch.object(module, "run_command", self.keeper(found)):
            host.run(["ip", "addr"], parse=lambda reply: reply, label="ip addr")
        self.reached(found)
        self.assertEqual(["ssh <HOST> sudo ip addr"], record.commands)

    @unittest.skipUnless(present("ingestion_host"), ABSENT)
    def test_the_ingestion_runner_reaches_the_named_machine_and_asks_the_binding_for_no_instance(self) -> None:
        module = import_runner("ingestion_host")
        found: list[tuple[str, list[str]]] = []
        target = mock.Mock(machine=mock.Mock(return_value=MACHINE))
        unread = mock.Mock(side_effect=AssertionError("the EC2 host's state was read"))
        with (
            mock.patch.object(module, "load_run", unread),
            mock.patch.object(module, "state_json", unread),
            mock.patch.object(module, "run_command", self.keeper(found)),
        ):
            host = module.Host({"ENVIRONMENT": "dev", "S3_BUCKET": "example-bucket"}, target)
            host.run(["true"])
        self.reached(found)
        self.assertEqual("", host.instance)

    def test_the_record_names_the_kind_of_the_target_alone(self) -> None:
        for name in runners():
            module = import_runner(name)
            for words, kind in (([], host_target.EC2_HOST), (MACHINE_WORDS, host_target.EXISTING_MACHINE)):
                for command in live_commands(name):
                    for placed in ([*command, *words], [*words, *command]):
                        with self.subTest(runner=name, command=command, words=len(words)):
                            self.kind_of_record(module, name, placed, kind)

    def kind_of_record(self, module: ModuleType, name: str, words: list[str], kind: str) -> None:
        kept: list[Any] = []

        def end(run: Any, *_: Any, **__: Any) -> int:
            kept.append(run.record)
            return 0

        def ended(record: Any, *_: Any, **__: Any) -> None:
            kept.append(record)

        with contextlib.ExitStack() as patches:
            if name == "stack_airbyte":
                patches.enter_context(mock.patch.object(module, "run_cases", ended))
                patches.enter_context(mock.patch.object(module.Record, "close", return_value=0))
                patches.enter_context(mock.patch.object(module.data_cache, "started", lambda action, _: action(None)))
            else:
                patches.enter_context(mock.patch.object(module.run_minimal, "minimal_run", end))
            code, text = self.main(module, name, words)
        self.assertEqual(1, len(kept), text)
        self.assertEqual(0, code)
        record = kept[0]
        self.assertTrue(record.environment["target"].startswith(kind) or record.environment["target"] == kind, record.environment["target"])
        self.assertEqual(kind == host_target.EXISTING_MACHINE, host_target.EXISTING_MACHINE in record.environment["target"])
        whole = repr({field.name: getattr(record, field.name, None) for field in dataclasses.fields(record)})
        for value in (NAME, *PRIVATE):
            self.assertNotIn(value, whole + text)


if __name__ == "__main__":
    unittest.main()
