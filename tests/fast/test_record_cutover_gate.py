"""The cutover from the Airbyte record load: no host boots its old services unguarded, and a release whose ``main`` moved during the cutover is refused.

The release before this one forwarded Airbyte's pods to Nessie, and its record connections could write ``main``. A stopped host starts those services at boot,
before any step of a deploy can reach it, so ``host-start`` refuses a host that has not been cut over unless the owner has deactivated the project access key
that the host holds: no sync can then read a copy or write a table file in the project's bucket, so none can commit to Nessie. The deploy records ``main``'s
head before it cuts over and requires the same head when it ends (``ansible/roles/airbyte/files/nessie_main_guard.py``). Nessie is stood in for.

Failure modes covered here, each with a passing control:

- ``host-start`` boots a host that was never cut over, or marks a host as cut over when its deploy failed.
- ``make host-start`` hands its program the owner's word, or goes on when something sets ``LEGACY_KEY_RETIRED``: only the launcher's own flag gives that word.
- The launcher takes another value than the exact 1 as the owner's word.
- A target that takes a confirmation code (``host-up``, ``storage-up``, ``host-destroy``) loses the code, expands it, splits it or hands its program an
  argument besides it.
- The head is recorded after a write that the old services made at boot, is recorded again after a failed deploy, or is not recorded at all.
- A deploy whose ``main`` moved is accepted, or a later deploy after a verified cutover is refused for the merges that followed it.
- The playbooks record after the route is retired, verify after the orchestration services start, or pass over a failure.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

import jinja2

from scripts import results
from scripts.infra import host, state_bootstrap
from scripts.process import run_command
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import group_variables

ROOT = Path(__file__).resolve().parents[2]
ROLE = ROOT / "ansible" / "roles" / "airbyte"
GUARD = ROLE / "files" / "nessie_main_guard.py"
RUN = "20260101t0000-abcdef"
HEAD, OTHER = "a" * 64, "b" * 64
NO_ANCESTOR = "2e1cfa82b035c26cbbbdae632cea070514eb8b773f616aaeaf668e2f0be8f10d"
BOOTED = 1_800_000_000.0
BEFORE_BOOT, AFTER_BOOT = "2027-01-14T00:00:00Z", "2027-01-16T00:00:00.5Z"
LAUNCHER_CONFIRMS = ".venv/bin/python -m scripts.infra.host start --legacy-key-retired=1"
MAKE_REFUSAL = f"make host-start never confirms the retired legacy key, so it takes no LEGACY_KEY_RETIRED: run {LAUNCHER_CONFIRMS}"


class Aws:
    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []

    def call(self, *arguments: str, **_: object) -> str:
        self.calls.append(arguments)
        return "running"


class HostStartTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        run = mock.Mock(run_id=RUN, backend="s3", provision_host=True)
        for name, value in (("ROOT", self.root),):
            self.enterContext(mock.patch.object(host, name, value))
        for name, found in (("load_run", run), ("state_json", {}), ("instance_id", "i-0123456789abcdef0")):
            self.enterContext(mock.patch.object(host, name, return_value=found))
        self.enterContext(mock.patch.object(host, "wait_until_reachable", return_value=host.Peer("platform-dev.example.ts.net", "nDEVICE")))
        for name in ("record_tailscale_device", "write_inventory"):
            self.enterContext(mock.patch.object(host, name))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.aws = Aws()

    def start(self, **keywords: Any) -> int:
        function: Any = host.host_start
        return int(function(self.aws, {"ENVIRONMENT": "dev"}, self.root / "binding.json", **keywords))

    def started(self) -> bool:
        return any("start-instances" in call for call in self.aws.calls)

    def test_a_host_that_has_not_been_cut_over_is_not_started_and_the_refusal_says_what_the_owner_must_do_first(self) -> None:
        with self.assertRaisesRegex(host.HostError, f"deactivate the project access key.*then run {re.escape(LAUNCHER_CONFIRMS)}$"):
            self.start()
        self.assertFalse(self.started())

    def test_with_the_owner_s_word_that_the_host_s_key_is_deactivated_the_host_starts_for_its_cutover(self) -> None:
        self.assertEqual(0, self.start(legacy_key_retired=True))
        self.assertTrue(self.started())

    def test_a_host_that_has_been_cut_over_starts_with_no_flag(self) -> None:
        record: Any = host.record_cutover
        record(RUN)
        self.assertEqual(0, self.start())
        self.assertTrue(self.started())

    def test_the_command_line_takes_the_flag_for_start_alone(self) -> None:
        with (
            mock.patch.object(sys, "argv", ["host", "up", "--legacy-key-retired=1"]),
            contextlib.redirect_stderr(io.StringIO()) as errors,
        ):
            self.assertEqual(2, host.main())
        self.assertEqual(results.line("notice_usage"), errors.getvalue())

    def from_launcher(self, *words: str) -> tuple[int, mock.Mock, mock.Mock, str]:
        """``host start`` with the given words, run through ``host.main`` with the configuration and the start stood in for."""
        errors = io.StringIO()
        with (
            mock.patch.object(sys, "argv", ["host", "start", *words]),
            mock.patch.object(host, "load_configuration", return_value={"AWS_PROFILE": "p", "AWS_REGION": "us-west-2"}) as loaded,
            mock.patch.object(host, "host_start", return_value=0) as started,
            contextlib.redirect_stderr(errors),
        ):
            code = host.main()
        return code, loaded, started, errors.getvalue()

    def test_control_the_launcher_takes_the_exact_value_1_as_the_owner_s_word_and_no_value_as_none(self) -> None:
        for words, retired in ((("--legacy-key-retired=1",), True), ((), False), (("--legacy-key-retired=",), False)):
            with self.subTest(words=words):
                code, _, started, _ = self.from_launcher(*words)
                self.assertEqual(0, code)
                self.assertIs(retired, started.call_args.kwargs["legacy_key_retired"])

    def test_any_other_value_is_refused_with_a_fixed_message_before_anything_is_read_or_started(self) -> None:
        typed = ("0", "false", "no", "yes", "true", "11", "01", "1 ", " 1", "1 1", "-1", "2")
        messages = set()
        for value in typed:
            with self.subTest(value=value):
                code, loaded, started, errors = self.from_launcher(f"--legacy-key-retired={value}")
                self.assertEqual(1, code)
                loaded.assert_not_called()
                started.assert_not_called()
                messages.add(errors)
        self.assertEqual({"--legacy-key-retired must be exactly 1 or unset: nothing was started\n"}, messages)


class MakeHostStartTest(unittest.TestCase):
    """``make -n`` prints the commands that Make would run and runs none, so no case starts a host."""

    def dry_run(self, *words: str, environment: dict[str, str] | None = None) -> tuple[int, str, str]:
        variables = {"PATH": "/usr/bin:/bin"} | (environment or {})
        result = run_command("make", ["--no-print-directory", "-C", str(ROOT), "-n", "host-start", *words], env=variables, timeout=30)
        return result.returncode, result.stdout, result.stderr

    def test_control_host_start_runs_the_launcher_with_no_confirmation(self) -> None:
        code, commands, errors = self.dry_run()
        self.assertEqual(0, code, errors)
        self.assertEqual([".venv/bin/python -m scripts.infra.host start"], commands.splitlines())

    def test_any_legacy_key_retired_from_any_source_fails_before_the_launcher_and_names_the_launcher_s_command(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        included: dict[str, str] = {}
        for name, text in (
            ("plain", "LEGACY_KEY_RETIRED := 1\n"),
            ("override", "override LEGACY_KEY_RETIRED := 1\n"),
            ("for_the_target", "host-start: LEGACY_KEY_RETIRED = 1\n"),
        ):
            (folder / f"{name}.mk").write_text(text)
            included[name] = str(folder / f"{name}.mk")
        routes: tuple[tuple[str, tuple[str, ...], dict[str, str]], ...] = (
            ("the command line, 1", ("LEGACY_KEY_RETIRED=1",), {}),
            ("the command line, another value", ("LEGACY_KEY_RETIRED=0",), {}),
            ("the command line, empty", ("LEGACY_KEY_RETIRED=",), {}),
            ("the command line, text for Make to expand", ("LEGACY_KEY_RETIRED=$(shell echo 1)",), {}),
            ("MAKEFLAGS", (), {"MAKEFLAGS": "LEGACY_KEY_RETIRED=1"}),
            ("the environment", (), {"LEGACY_KEY_RETIRED": "1"}),
            ("the environment with -e", ("-e",), {"LEGACY_KEY_RETIRED": "1"}),
            ("the environment with -e, empty", ("-e",), {"LEGACY_KEY_RETIRED": ""}),
            ("an included file", (), {"MAKEFILES": included["plain"]}),
            ("an included file that overrides", (), {"MAKEFILES": included["override"]}),
            ("an included file that sets it for the target", (), {"MAKEFILES": included["for_the_target"]}),
        )
        for label, words, environment in routes:
            with self.subTest(label):
                code, commands, errors = self.dry_run(*words, environment=environment)
                self.assertNotEqual(0, code, commands)
                self.assertEqual("", commands, "no command of the target is run")
                self.assertIn(f"*** {MAKE_REFUSAL}.  Stop.", errors)


# The targets that take a confirmation code, each with the module and the command that it runs.
CONFIRMING = {
    "host-up": ("scripts.infra.host", "up"),
    "storage-up": ("scripts.infra.storage", "up"),
    "host-destroy": ("scripts.infra.teardown", "destroy"),
}
RECORD_ARGUMENTS = "PYTHON=printf '%s\\0'"


class MakeConfirmationTest(unittest.TestCase):
    """What the real targets that take a confirmation code hand their programs. Make runs a copy of the Makefile in an empty folder, with ``printf`` in place of
    Python so that a NUL ends each argument. If the stand-in did not take, the folder holds no program to run, so no case acts on a host."""

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.folder / "Makefile").write_text((ROOT / "Makefile").read_text())

    def make(self, *words: str, environment: dict[str, str] | None = None) -> tuple[int, str, str]:
        variables = {"PATH": "/usr/bin:/bin"} | (environment or {})
        result = run_command("make", ["--no-print-directory", *words], cwd=self.folder, env=variables, timeout=30)
        return result.returncode, result.stdout, result.stderr

    def arguments(self, target: str, *words: str, environment: dict[str, str] | None = None) -> list[str]:
        """The arguments after the module and its command. Anything else that Make prints would stand before them and fail the case."""
        code, output, errors = self.make("-s", target, RECORD_ARGUMENTS, *words, environment=environment)
        self.assertEqual(0, code, errors)
        found = output.split("\0")
        self.assertEqual("", found[-1], output)
        module, command = CONFIRMING[target]
        self.assertEqual(["-m", module, command], found[:3], output)
        return found[3:-1]

    def without_a_code(self, target: str) -> list[str]:
        return ["--confirm="] if target == "host-destroy" else []

    def test_control_a_code_arrives_as_the_confirmation_and_no_code_gives_no_approval(self) -> None:
        for target in CONFIRMING:
            with self.subTest(target):
                self.assertEqual(["--confirm=0a1b2c3d"], self.arguments(target, "CONFIRM=0a1b2c3d"))
                self.assertEqual(["--confirm=0a1b2c3d"], self.arguments(target, environment={"CONFIRM": "0a1b2c3d"}))
                self.assertEqual(self.without_a_code(target), self.arguments(target))
                self.assertEqual(self.without_a_code(target), self.arguments(target, "CONFIRM="))

    def test_any_text_in_confirm_arrives_whole_and_raw_as_one_value_that_adds_no_argument(self) -> None:
        typed = (
            "ab cd",
            "abc --aistor-repair",
            "--aistor-repair",
            'abc" --aistor-repair "',
            'a" "--aistor-repair',
            "abc' 'def",
            "abc; echo --aistor-repair",
            "abc $$(echo x) `echo y` ${HOME} * \\ #",
        )
        for target in CONFIRMING:
            for value in typed:
                for label, words, environment in (("the command line", (f"CONFIRM={value}",), {}), ("the environment", (), {"CONFIRM": value})):
                    with self.subTest(label, target=target, value=value):
                        self.assertEqual([f"--confirm={value}"], self.arguments(target, *words, environment=environment))

    def test_make_expands_and_runs_nothing_that_confirm_holds(self) -> None:
        typed = ("$(info REVIEW_MARKER)", "$(shell touch expanded)", "$(warning REVIEW_MARKER)", "$(error REVIEW_MARKER)", "$(PYTHON)")
        for target in CONFIRMING:
            for value in typed:
                for label, words, environment in (("the command line", (f"CONFIRM={value}",), {}), ("the environment", (), {"CONFIRM": value})):
                    with self.subTest(label, target=target, value=value):
                        self.assertEqual([f"--confirm={value}"], self.arguments(target, *words, environment=environment))
                        self.assertEqual(["Makefile"], [path.name for path in self.folder.iterdir()])

    def test_the_program_s_environment_holds_the_code_once_and_no_confirm_of_its_own(self) -> None:
        for target in CONFIRMING:
            for label, words, environment in (("the command line", ("CONFIRM=0a1b2c3d",), {}), ("the environment", (), {"CONFIRM": "0a1b2c3d"})):
                with self.subTest(label, target=target):
                    code, output, errors = self.make("-s", target, "PYTHON=env; :", *words, environment=environment)
                    self.assertEqual(0, code, errors)
                    names = [line.partition("=")[0] for line in output.splitlines() if line.partition("=")[2] == "0a1b2c3d"]
                    self.assertEqual(["HOST_CONFIRM"], names)

    def test_a_code_that_an_included_file_assigns_to_one_target_reaches_that_target_s_program(self) -> None:
        for target in CONFIRMING:
            (self.folder / "included.mk").write_text(f"{target}: CONFIRM := 0a1b2c3d\n")
            with self.subTest("read first", target=target):
                self.assertEqual(["--confirm=0a1b2c3d"], self.arguments(target, environment={"MAKEFILES": "included.mk"}))
            with self.subTest("read after the Makefile", target=target):
                self.assertEqual(["--confirm=0a1b2c3d"], self.arguments(target, "-f", "Makefile", "-f", "included.mk"))
            for other in set(CONFIRMING) - {target}:
                with self.subTest("another target", target=target, other=other):
                    self.assertEqual(self.without_a_code(other), self.arguments(other, environment={"MAKEFILES": "included.mk"}))

    def test_no_other_make_setting_replaces_the_code_that_confirm_gave(self) -> None:
        (self.folder / "included.mk").write_text("override HOST_CONFIRM := planted\n")
        routes: tuple[tuple[str, tuple[str, ...], dict[str, str]], ...] = (
            ("the helper on the command line", ("HOST_CONFIRM=planted",), {}),
            ("MAKEFLAGS sets the helper", (), {"MAKEFLAGS": "HOST_CONFIRM=planted"}),
            ("the helper from the environment with -e", ("-e",), {"HOST_CONFIRM": "planted"}),
            ("an included file overrides the helper", (), {"MAKEFILES": "included.mk"}),
        )
        for target in CONFIRMING:
            for label, words, environment in routes:
                with self.subTest(label, target=target):
                    self.assertEqual(["--confirm=0a1b2c3d"], self.arguments(target, "CONFIRM=0a1b2c3d", *words, environment=environment))
                    self.assertEqual(self.without_a_code(target), self.arguments(target, *words, environment=environment))

    def test_make_n_shows_one_fixed_command_for_every_code_and_evaluates_none_of_it(self) -> None:
        """``make -n`` prints the commands and runs none. A code that Make expanded or put on the shell line would change what it prints."""
        for target, (module, command) in CONFIRMING.items():
            for value in ("0a1b2c3d", "$(info REVIEW_MARKER)", "ab cd", 'a" "--aistor-repair'):
                with self.subTest(target=target, value=value):
                    code, output, errors = self.make("-n", target, f"CONFIRM={value}")
                    self.assertEqual(0, code, errors)
                    self.assertEqual([f'.venv/bin/python -m {module} {command} --confirm="$HOST_CONFIRM"'], output.splitlines())


class HostUpMarksTheCutoverTest(unittest.TestCase):
    def up(self, *, fails_at: str | None) -> bool:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))

        def playbook(run_id: str, address: str, variables: dict[str, Any], name: str = "host.yml") -> None:
            self.assertFalse((root / "runs" / RUN / "record_cutover_done").exists(), "not marked before the last playbook has passed")
            if name == fails_at:
                raise host.FixedHostError("the Ansible step failed")

        run = mock.Mock(run_id=RUN, backend="s3", provision_host=True)
        quiet = (
            "apply_plan",
            "write_inventory",
            "state_json",
            "instance_id",
            "saved_plan",
            "require_current_inputs",
            "planned_heavy_figure",
            "record_tailscale_device",
            "place_external_secrets",
            "report_aistor_state",
            "platform_commit",
            "licence_fact",
            "registry_user",
        )
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(host, "ROOT", root))
            stack.enter_context(mock.patch.object(host, "load_run", return_value=run))
            stack.enter_context(mock.patch.object(state_bootstrap, "create", return_value=0))
            for name in quiet:
                stack.enter_context(mock.patch.object(host, name))
            for name in ("workload_variables", "heavy_memory_variables", "deploy_variables"):
                stack.enter_context(mock.patch.object(host, name, return_value={}))
            stack.enter_context(mock.patch.object(host, "wait_until_reachable", return_value=host.Peer("platform-dev.example.ts.net", "nDEVICE")))
            stack.enter_context(mock.patch.object(host, "place_aistor_licence", return_value="placed"))
            stack.enter_context(mock.patch.object(host, "run_ansible", side_effect=playbook))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            with contextlib.suppress(host.FixedHostError):
                host.host_up(mock.Mock(), {"ENVIRONMENT": "dev", "AWS_REGION": "us-west-2", "AWS_PROFILE": "p"}, root / "absent.json", "code")
        return (root / "runs" / RUN / "record_cutover_done").is_file()

    def test_a_host_is_marked_as_cut_over_only_when_every_playbook_of_its_deploy_passed(self) -> None:
        self.assertTrue(self.up(fails_at=None))
        for playbook in ("host.yml", "stack.yml", "storage.yml", "connection.yml"):
            with self.subTest(fails_at=playbook):
                self.assertFalse(self.up(fails_at=playbook))


def load_guard() -> ModuleType:
    spec = importlib.util.spec_from_file_location("nessie_main_guard", GUARD)
    if spec is None or spec.loader is None:
        raise AssertionError("the guard cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Nessie:
    def __init__(self, head: str = HEAD, committed: str = BEFORE_BOOT, history_head: str | None = None) -> None:
        self.head, self.committed, self.history_head = head, committed, history_head
        self.calls: list[str] = []

    def fetch(self, path: str) -> Any:
        self.calls.append(path)
        if path == "/trees/main":
            return {"reference": {"type": "BRANCH", "name": "main", "hash": self.head}}
        return {"logEntries": [{"commitMeta": {"hash": self.history_head or self.head, "commitTime": self.committed}}], "hasMore": False}


class EmptyNessie:
    """A ``main`` with no commit: its head is the hash that the configuration gives for an empty history, and its history holds no entry."""

    def __init__(self, head: str = NO_ANCESTOR, configuration: Any = None, history: Any = None) -> None:
        self.head = head
        self.configuration = {"defaultBranch": "main", "noAncestorHash": NO_ANCESTOR} if configuration is None else configuration
        self.history = {"logEntries": [], "hasMore": False} if history is None else history

    def fetch(self, path: str) -> Any:
        if path == "/config":
            return self.configuration
        if path == "/trees/main":
            return {"reference": {"type": "BRANCH", "name": "main", "hash": self.head}}
        return self.history


class MainGuardTest(unittest.TestCase):
    def setUp(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.state, self.legacy = folder / "cutover_main.json", folder / "record_route_policy.yaml"
        self.legacy.write_text("kind: NetworkPolicy\n")
        self.guard: Any = load_guard()

    def record(self, nessie: Nessie | EmptyNessie) -> str:
        return str(self.guard.record(nessie.fetch, self.state, self.legacy, BOOTED))

    def test_control_the_head_is_recorded_once_and_a_deploy_that_leaves_main_alone_is_verified_and_then_forgotten(self) -> None:
        self.assertEqual("recorded", self.record(Nessie()))
        self.assertEqual({"main": HEAD}, json.loads(self.state.read_text()))
        self.assertEqual("verified", self.guard.verify(Nessie().fetch, self.state))
        self.assertFalse(self.state.exists())
        self.legacy.unlink()
        self.assertEqual("not_needed", self.record(Nessie(OTHER)))
        self.assertEqual("no_cutover", self.guard.verify(Nessie(OTHER).fetch, self.state), "a later merge does not refuse a later deploy")

    def test_a_host_that_never_had_the_old_route_asks_nessie_nothing(self) -> None:
        self.legacy.unlink()
        nessie = Nessie()
        self.assertEqual("not_needed", self.record(nessie))
        self.assertEqual([], nessie.calls)

    def test_a_commit_on_main_since_the_host_started_stops_the_deploy_and_stays_refused_after_a_restart(self) -> None:
        with self.assertRaisesRegex(self.guard.GuardError, "main_moved_since_boot"):
            self.record(Nessie(committed=AFTER_BOOT))
        later_boot = BOOTED + 10 * 86400
        with self.assertRaisesRegex(self.guard.GuardError, "main_moved_since_boot"):
            self.guard.record(Nessie(committed=AFTER_BOOT).fetch, self.state, self.legacy, later_boot)
        with self.assertRaisesRegex(self.guard.GuardError, "main_moved"):
            self.guard.verify(Nessie(committed=AFTER_BOOT).fetch, self.state)
        self.assertTrue(self.state.exists(), "the refusal is kept until the owner removes it")

    def test_a_retry_after_a_failed_deploy_keeps_the_first_head_and_a_moved_main_refuses_the_release_and_stays_refused(self) -> None:
        self.record(Nessie())
        self.assertEqual("kept", self.record(Nessie(OTHER)))
        for _ in range(2):
            with self.assertRaisesRegex(self.guard.GuardError, "main_moved"):
                self.guard.verify(Nessie(OTHER).fetch, self.state)
        self.assertEqual({"main": HEAD}, json.loads(self.state.read_text()))

    def test_a_main_with_no_commit_is_recorded_and_verified_and_its_first_commit_during_the_cutover_refuses_the_release(self) -> None:
        self.assertEqual("recorded", self.record(EmptyNessie()))
        self.assertEqual({"main": NO_ANCESTOR}, json.loads(self.state.read_text()))
        with self.assertRaisesRegex(self.guard.GuardError, "main_moved"):
            self.guard.verify(Nessie(OTHER).fetch, self.state)
        self.assertEqual("verified", self.guard.verify(EmptyNessie().fetch, self.state))

    def test_an_empty_history_is_refused_unless_the_head_is_the_no_ancestor_hash_that_nessie_gives(self) -> None:
        for label, nessie in (
            ("a head that has commits", EmptyNessie(head=HEAD)),
            ("a configuration with no hash of an empty history", EmptyNessie(configuration={"defaultBranch": "main"})),
            ("a configuration with another hash", EmptyNessie(configuration={"noAncestorHash": OTHER})),
            ("a configuration that is not an object", EmptyNessie(configuration=[NO_ANCESTOR])),
            ("a head and a configured hash that are not hashes", EmptyNessie(head="main", configuration={"noAncestorHash": "main"})),
            ("more pages of the history", EmptyNessie(history={"logEntries": [], "hasMore": True})),
            ("no word on more pages", EmptyNessie(history={"logEntries": []})),
            ("no list of entries", EmptyNessie(history={"hasMore": False})),
            ("entries that are not a list", EmptyNessie(history={"logEntries": {}, "hasMore": False})),
            ("no history at all", EmptyNessie(history=[])),
        ):
            with self.subTest(label), self.assertRaisesRegex(self.guard.GuardError, "unreadable"):
                self.record(nessie)
        self.assertFalse(self.state.exists())

    def test_an_answer_that_is_not_the_head_and_its_newest_commit_is_refused(self) -> None:
        for label, nessie in (
            ("a history of another head", Nessie(history_head=OTHER)),
            ("a head that is not a hash", Nessie(head="main")),
            ("a time that is not a time", Nessie(committed="yesterday")),
        ):
            with self.subTest(label), self.assertRaisesRegex(self.guard.GuardError, "unreadable"):
                self.record(nessie)
        self.assertFalse(self.state.exists())

    def test_the_command_line_prints_one_fixed_word_and_fails_on_a_refusal(self) -> None:
        self.record(Nessie())
        arguments = ["verify", "--nessie", "http://127.0.0.1:19120/api/v2", "--state", str(self.state), "--wait-seconds", "1"]
        for nessie, code, word in ((Nessie(OTHER), 1, "main_moved"), (Nessie(), 0, "verified")):
            output, errors = io.StringIO(), io.StringIO()
            with (
                mock.patch.object(self.guard, "http_fetch", return_value=nessie.fetch),
                contextlib.redirect_stdout(output),
                contextlib.redirect_stderr(errors),
            ):
                self.assertEqual(code, self.guard.main(arguments))
            self.assertEqual(word, (output.getvalue() + errors.getvalue()).strip())


class PlaybookTest(unittest.TestCase):
    def tasks(self, name: str) -> list[dict[str, Any]]:
        found: Any = load_yaml((ROLE / "tasks" / name).read_text())
        return list(found)

    def test_the_head_is_recorded_after_the_route_is_gone_before_anything_is_retired_and_verified_before_the_orchestration_starts(self) -> None:
        host_playbook: Any = load_yaml((ROOT / "ansible" / "host.yml").read_text())
        before = [task["ansible.builtin.include_role"]["tasks_from"] for task in host_playbook[0]["pre_tasks"] if "ansible.builtin.include_role" in task]
        self.assertEqual(["remove_record_forwarder.yml", "record_main_head.yml"], before)
        connection: Any = load_yaml((ROOT / "ansible" / "connection.yml").read_text())
        tasks = [inner for task in connection[0]["tasks"] for inner in task.get("block", [task])]
        after = [task["ansible.builtin.include_role"]["tasks_from"] for task in tasks if "ansible.builtin.include_role" in task]
        self.assertEqual(["connection.yml", "verify_main_head.yml", "aistor_bucket_ready.yml", "start_orchestration.yml"], after)

    def test_both_steps_run_the_guard_with_a_deadline_and_pass_over_no_failure(self) -> None:
        for name, action in (("record_main_head.yml", "record"), ("verify_main_head.yml", "verify")):
            with self.subTest(name):
                (task,) = [task for task in self.tasks(name) if "ansible.builtin.script" in task]
                command = task["ansible.builtin.script"]["cmd"]
                self.assertIn(f"nessie_main_guard.py {action} ", command)
                self.assertIn("--state {{ airbyte_directory }}/cutover_main.json", command)
                self.assertIn("timeout", task)
                for passed_over in ("failed_when", "ignore_errors"):
                    self.assertNotIn(passed_over, task)
        (task,) = [task for task in self.tasks("record_main_head.yml") if "ansible.builtin.script" in task]
        self.assertIn("--legacy {{ airbyte_directory }}/record_route_policy.yaml", task["ansible.builtin.script"]["cmd"])

    def test_both_steps_render_from_the_deploy_s_variables_alone_and_read_the_port_that_the_host_settings_publish_nessie_on(self) -> None:
        deploy = group_variables() | {"role_path": str(ROLE)}
        rendering = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False)  # noqa: S701 (the text is a command line, not a page)

        def rendered(value: Any) -> Any:
            """Every text of a task, as Ansible would template it: a variable that the deploy does not give is an error."""
            if isinstance(value, dict):
                return {key: rendered(item) for key, item in value.items()}
            if isinstance(value, list):
                return [rendered(item) for item in value]
            if not isinstance(value, str):
                return value
            for _ in range(5):
                if "{{" not in value:
                    break
                value = rendering.from_string(value).render(deploy)
            return value

        for name in ("record_main_head.yml", "verify_main_head.yml"):
            with self.subTest(name):
                (task,) = rendered(self.tasks(name))
                command = task["ansible.builtin.script"]["cmd"]
                self.assertIn(f"{ROLE}/files/nessie_main_guard.py ", command)
                self.assertIn(" --nessie http://127.0.0.1:19120/api/v2 ", command)
                self.assertIn(" --state /opt/platform/airbyte/cutover_main.json", command)
        settings = (ROOT / "ansible" / "roles" / "compose_stack" / "tasks" / "render_environment.yml").read_text()
        self.assertIn("      NESSIE_HOST_PORT={{ compose_stack_nessie_port }}\n", settings)
        published: Any = load_yaml((ROOT / "compose" / "services" / "nessie.yml").read_text())
        self.assertEqual(["127.0.0.1:${NESSIE_HOST_PORT:-19120}:19120"], published["services"]["nessie"]["ports"])

    def test_the_readme_states_the_block_on_the_gateway_s_address_its_proof_and_what_it_does_not_cover(self) -> None:
        text = (ROOT / "README.md").read_text()
        self.assertIn("keeps every pod of Airbyte's namespace from the host's Tailscale address, on every port", text)
        self.assertIn("covers only the control of the block: the host reads its one Tailscale address and connects to it on port 9445", text)
        self.assertIn("are recorded as not run and move to M4 Part B, so until then no run shows that a pod is refused the address", text)
        self.assertIn("proves nothing about another path from a pod to Nessie", text)
        self.assertNotIn("Proposed limit, for the owner to decide", text)
        self.assertIn("drops all traffic from the k3s pod network to that address", text)
        self.assertIn("`pod-guard.service` loads the same two files at boot, before k3s, which requires it", text)
        self.assertIn("A deploy reads the address once, in the host playbook.", text)
        self.assertIn("The host's own connections to the address arrive on the loopback interface, which the rule exempts", text)
        self.assertIn("`nc -z -w 5 -s <BRIDGE_ADDRESS> <TAILSCALE_ADDRESS> 9445` on the host exits 0", text)
        self.assertIn(f"run `{LAUNCHER_CONFIRMS}` once", text)
        self.assertNotIn("make host-start LEGACY_KEY_RETIRED=1", text)

    def test_the_readme_states_the_block_on_the_bridge_address_its_two_limits_and_its_proof(self) -> None:
        text = (ROOT / "README.md").read_text()
        self.assertIn("drops everything that a pod starts to the k3s bridge address except TCP to PostgreSQL's port", text)
        self.assertIn(
            "The host rule cannot tell namespaces apart, so ports 5432, 9000 and 9100 on the bridge address are open to every pod of the pod network", text
        )
        self.assertIn("stops the deploy, with fixed text that counts the namespaces and names none, when one has none", text)
        self.assertIn("when one has none or when a namespace is not on the list", text)
        self.assertIn("It refuses, for every user, the deploy's own included, to create a namespace that is not on the list", text)
        self.assertIn("The refusals have not been shown on a live host yet. Until they are, the earlier limit stays", text)
        self.assertNotIn("remove the policy and run the deploy again", text, "the admission policy refuses that deletion while its binding is there")
        for step in (
            "To change or delete a deny policy, or to delete a namespace that holds one or is not on the list:",
            "1. Remove the binding: `sudo k3s kubectl delete validatingadmissionpolicybinding namespace-admission`.",
            "2. Make the change by hand, or leave the change to the deploy.",
            "3. Run the deploy. It applies the network policies first and the binding after them, so its own change of a deny policy is not refused.",
        ):
            self.assertIn(step, text)
        self.assertIn(
            "On a new host, the bridge rules are not loaded from the first start of k3s until that step; the deploy makes the API forwarder only later.", text
        )
        self.assertIn("The stack playbook takes the bridge address and the three ports from that file", text)
        for step in (
            "cannot connect to port 8001, the API forwarder's, of `<BRIDGE_ADDRESS>`",
            "the same pod connects to ports 5432, 9000 and 9100 of that address",
            "`nc -z -w 5 -s <BRIDGE_ADDRESS> <COREDNS_POD_ADDRESS> 53` on the host exits 0",
            "stay ready under their health checks",
            "After a reboot of the host, `sudo nft list table inet pod_guard` shows both chains again",
        ):
            self.assertIn(step, text)


if __name__ == "__main__":
    unittest.main()
