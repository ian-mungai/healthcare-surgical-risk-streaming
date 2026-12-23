"""The end-to-end runners turn a Compose profile on in one place: the profiles file of the stack's compose folder, as the deploy does.

A runner on the deployed host reads ``/opt/platform/compose/profiles.env``, which the connection playbook writes after its bucket check. A runner on its own
copy of the compose folder writes ``COMPOSE_PROFILES`` into a ``profiles.env`` there, and a runner of its own Compose file writes one in its work folder. Every
Compose command of a runner reads the file through ``--env-file`` (``host_mode.stack_env_files``) and no command names the profile, so a command that names
no service (``up``, ``down``, ``stop``, ``logs``, ``config``) selects the profiled services exactly as the file says. The runners are untracked; each case
is skipped where its runner is not in the checkout.
"""

from __future__ import annotations

import ast
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import yaml

from scripts.process import CompletedProcess
from scripts.stack.groups import AISTOR_STATE_NAME, Settings, find_group, require_readiness_records
from scripts.stack.limits import load_limits
from tests.fast import data_cache, host_mode
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import E2E, import_runner, present

ROOT = Path(__file__).resolve().parents[2]
DEPLOYED = "/opt/platform/compose"


def env_files(words: list[str]) -> list[str]:
    return [words[index + 1] for index, word in enumerate(words) if word == "--env-file"]


def named_profiles(words: list[str]) -> set[str]:
    return {words[index + 1] for index, word in enumerate(words) if word == "--profile"}


def profiles_of(service: str) -> set[str]:
    """The Compose profiles of a service of the project, from its file under ``compose/services``."""
    document = yaml.safe_load((ROOT / "compose" / "services" / f"{service}.yml").read_text())
    return set(document["services"][service].get("profiles", []))


class HelperTest(unittest.TestCase):
    def test_a_compose_folder_gives_the_limits_the_host_settings_and_the_profiles_file_in_the_deploys_order(self) -> None:
        self.assertEqual(
            [f"{DEPLOYED}/limits.env", f"{DEPLOYED}/host.env", f"{DEPLOYED}/profiles.env"],
            host_mode.stack_env_files(DEPLOYED),
        )
        self.assertEqual(
            ["--env-file", f"{DEPLOYED}/limits.env", "--env-file", f"{DEPLOYED}/host.env", "--env-file", f"{DEPLOYED}/profiles.env"],
            host_mode.env_file_arguments(DEPLOYED),
        )

    def test_the_profiles_file_of_a_runners_own_folder_turns_on_exactly_the_profiles_named(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            path = host_mode.write_profiles(folder, ("lake",))
            self.assertEqual(folder / "profiles.env", path)
            self.assertEqual({"COMPOSE_PROFILES": "lake"}, host_mode.read_env_file(path.read_text()))
            host_mode.write_profiles(folder, ("replay", "stream"))
            self.assertEqual({"COMPOSE_PROFILES": "replay,stream"}, host_mode.read_env_file(path.read_text()))
            host_mode.write_profiles(folder, ())
            self.assertEqual({}, host_mode.read_env_file(path.read_text()))


@unittest.skipUnless(all(map(present, ("catalog_proof", "secret_sinks", "stack_dagster"))), "a runner is not in this checkout")
class ProjectStackTest(unittest.TestCase):
    """The runners of the project's own Compose files read the profiles file of the folder that they run in and name no profile."""

    def assert_reads_the_profiles_file(self, words: list[str], directory: str) -> None:
        self.assertEqual(host_mode.stack_env_files(directory), env_files(words))
        self.assertNotIn("--profile", words)

    def test_catalog_proof_on_a_copy_and_on_the_host(self) -> None:
        proof = import_runner("catalog_proof")
        local = proof.Stack(proof.Local(Path("/scratch/compose"), Path("/scratch/secrets"), "p_local"), proof.Record(feature="f", slug="s", rerun="none"))
        self.assert_reads_the_profiles_file(local.compose, "/scratch/compose")

    def test_secret_sinks(self) -> None:
        sinks = import_runner("secret_sinks")
        # The runner is in the minimal form since the ingestion lane joined: its stack takes the minimal record of its own regression case.
        stack = sinks.Stack(sinks.Local(Path("/scratch"), "p_sinks", {}), sinks.regression_record(), [])
        self.assert_reads_the_profiles_file(stack.compose, "/scratch/compose")

    def test_stack_dagster_and_stack_groups_which_shares_its_stack(self) -> None:
        dagster = import_runner("stack_dagster")
        stack = dagster.Stack(
            dagster.Local(Path("/scratch/compose"), Path("/scratch/secrets"), "p_dagster", gate_record()),
            dagster.Record(feature="f", slug="s", rerun="none"),
            [],
        )
        self.assert_reads_the_profiles_file(stack.compose, "/scratch/compose")

    def test_catalog_proofs_engine_read_turns_on_the_profiles_of_both_services_it_reads(self) -> None:
        """A15: a ``--profile`` flag replaces ``COMPOSE_PROFILES`` of the profiles file, so the read of Trino's and the Spark service's settings names the
        profile of each service it reads, or Trino (profile ``lake``) is not in the rendered document."""
        proof = import_runner("catalog_proof")
        stack = proof.Stack(proof.Local(Path("/scratch/compose"), Path("/scratch/secrets"), "p_local"), proof.Record(feature="f", slug="s", rerun="none"))
        sent: list[list[str]] = []

        def compose_out(*arguments: str, **_: Any) -> tuple[int, str]:
            sent.append(list(arguments))
            return 1, ""

        stack.compose_out = compose_out
        proof.engine_locations(stack)
        (words,) = sent
        named = named_profiles(words)
        for service in ("trino", proof.service_of(proof.SPARK_JOB)):
            self.assertTrue(profiles_of(service) <= named, f"the read of the engines' settings leaves out the profile of {service}")

    def test_a_runners_copy_of_the_compose_folder_turns_the_lake_profile_on(self) -> None:
        proof = import_runner("catalog_proof")
        with tempfile.TemporaryDirectory() as made:
            # The run's scratch folder is made through the layer, as a run makes it, so that what the runner puts in it is the run's own.
            scratch = Path(made) / "scratch"
            data_cache.make_folder(scratch)
            compose, _ = proof.prepare_local(scratch, (), lambda _folder: "", [15001, 15002, 15003])
            self.assertEqual({"COMPOSE_PROFILES": "lake"}, host_mode.read_env_file((compose / "profiles.env").read_text()))


@unittest.skipUnless(present("stack_groups"), "a runner is not in this checkout")
class GroupsRunnerTest(unittest.TestCase):
    """The group runner's compose folder holds the AIStor step's record that its case claims: AIStor skipped (the run starts no AIStor), so group-up of
    the always-on group finds the deploy's records and leaves AIStor and the services that use the lake out."""

    def test_the_always_on_group_passes_the_readiness_check_of_the_runners_compose_folder(self) -> None:
        runner = import_runner("stack_groups")
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            groups = SimpleNamespace(compose=folder / "compose", secrets_folder=folder / "secrets", project="p_groups")
            runner.prepare(groups, 15001, 15002, "999")
            settings = Settings(compose_directory=groups.compose, project="p_groups")
            group = find_group(load_limits(settings.limits_file), "supporting")
            require_readiness_records(settings, group)
            self.assertEqual("skipped", (groups.compose / AISTOR_STATE_NAME).read_text().strip())


@unittest.skipUnless(all(map(present, ("stack_replay", "stream_features"))), "a runner is not in this checkout")
class OwnComposeFileTest(unittest.TestCase):
    """The replay and streaming runners run a Compose file of their own: its profiles are turned on by a profiles file in the run's work folder."""

    def sent(self, stack: Any, *words: str) -> list[str]:
        captured: list[list[str]] = []

        def docker(*arguments: str, **_: Any) -> CompletedProcess[str]:
            captured.append(list(arguments))
            return CompletedProcess(list(arguments), 0, "", "")

        stack.docker = docker
        stack.compose(*words)
        (command,) = captured
        return command

    def build(self, module: Any, work: Path, *extra: str) -> Any:
        run_dir = work / "run"
        run_dir.mkdir()
        registry = SimpleNamespace(run="0123abcd")
        record = SimpleNamespace()
        return module(record, registry, *extra, work, run_dir)

    def test_the_replay_stack_names_no_profile_and_its_profiles_file_turns_replay_on(self) -> None:
        replay = import_runner("stack_replay")
        with tempfile.TemporaryDirectory() as scratch:
            work = Path(scratch)
            stack = self.build(replay.Stack, work, "replay:test")
            command = self.sent(stack, "ps", "--all")
            self.assertNotIn("--profile", command)
            (path,) = env_files(command)
            self.assertEqual(str(work / "profiles.env"), path)
            self.assertEqual({"COMPOSE_PROFILES": "replay"}, host_mode.read_env_file(Path(path).read_text()))

    def test_the_streaming_stack_names_no_profile_and_its_profiles_file_turns_its_four_profiles_on(self) -> None:
        stream = import_runner("stream_features")
        with tempfile.TemporaryDirectory() as scratch:
            work = Path(scratch)
            stack = self.build(stream.StreamStack, work, "replay:test", "spark:test")
            command = self.sent(stack, "ps", "--all")
            self.assertNotIn("--profile", command)
            (path,) = env_files(command)
            self.assertEqual({"COMPOSE_PROFILES": "replay,stream,probe,batch"}, host_mode.read_env_file(Path(path).read_text()))


def tail(node: ast.AST) -> str:
    """The end of a path written in a runner: a string, the last text of an f-string, the last part of a ``/`` join or the path given to ``str``."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr) and node.values:
        return tail(node.values[-1])
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        return tail(node.right)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "str" and len(node.args) == 1:
        return tail(node.args[0])
    return ""


def is_stack_file(node: ast.AST, name: str) -> bool:
    """``node`` is the path of the stack's own env file ``name``, not the file of the same name in the caddy folder."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        return tail(node.right) == name and tail(node.left) != "caddy"
    text = tail(node)
    return text == name or (text.endswith(f"/{name}") and not text.endswith(f"caddy/{name}"))


def joined_items(node: ast.AST) -> list[ast.expr] | None:
    """The items of a list or tuple, or of lists and tuples joined with ``+``, or None for any other node."""
    if isinstance(node, (ast.List, ast.Tuple)):
        return list(node.elts)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = joined_items(node.left), joined_items(node.right)
        return None if left is None or right is None else left + right
    return None


def unread_profiles(tree: ast.AST) -> list[int]:
    """The lines where a runner names the stack's limits.env and host.env together without its profiles.env: in a list or tuple of paths (also lists joined
    with ``+``, read as one), or in a command written as text."""
    lines = []
    parts: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.BinOp) and joined_items(node) is not None:
            parts.update(id(operand) for operand in (node.left, node.right))
    for node in ast.walk(tree):
        if isinstance(node, (ast.List, ast.Tuple, ast.BinOp)) and (items := joined_items(node)) is not None and id(node) not in parts:
            names = {name for name in ("limits.env", "host.env", "profiles.env") if any(is_stack_file(item, name) for item in items)}
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and "--env-file" in node.value:
            names = {name for name in ("limits.env", "host.env", "profiles.env") if name in node.value}
        else:
            continue
        if names == {"limits.env", "host.env"}:
            lines.append(node.lineno)
    return lines


def writes_host_settings(tree: ast.AST) -> bool:
    """The runner writes the host settings of a copy of the compose folder (``<folder> / "host.env"``, not the caddy folder's)."""
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "write_text"
            and is_stack_file(node.func.value, "host.env")
        ):
            return True
    return False


def writes_profiles(tree: ast.AST) -> bool:
    return any(isinstance(node, ast.Attribute) and node.attr == "write_profiles" for node in ast.walk(tree))


class ScanTest(unittest.TestCase):
    def test_a_list_of_env_files_joined_with_plus_is_read_as_one_list(self) -> None:
        tree = ast.parse('files = ["--env-file", f"{d}/limits.env"] + ["--env-file", f"{d}/host.env"]\n')
        self.assertEqual([1], unread_profiles(tree))
        tree = ast.parse('files = ["--env-file", f"{d}/limits.env"] + ["--env-file", f"{d}/host.env"] + ["--env-file", f"{d}/profiles.env"]\n')
        self.assertEqual([], unread_profiles(tree))


class EveryRunnerTest(unittest.TestCase):
    """The class: every runner present in the checkout reads the profiles file wherever it reads the stack's two other env files, and a runner that
    writes the host settings of its own copy of the compose folder writes the profiles file there too."""

    def runners(self) -> dict[str, ast.AST]:
        found: dict[str, ast.AST] = {path.name: ast.parse(path.read_text(), filename=str(path)) for path in sorted(E2E.glob("*.py"))}
        if not found:
            self.skipTest("no runner is in this checkout")
        return found

    def test_no_runner_reads_the_two_env_files_without_the_profiles_file(self) -> None:
        found = {name: lines for name, tree in self.runners().items() if (lines := unread_profiles(tree))}
        self.assertEqual({}, found, "a runner names limits.env and host.env without profiles.env: the file and the lines")

    def test_a_runner_that_writes_a_copys_host_settings_writes_its_profiles_file(self) -> None:
        found = sorted(name for name, tree in self.runners().items() if writes_host_settings(tree) and not writes_profiles(tree))
        self.assertEqual([], found, "a runner writes host.env in its copy of the compose folder and no profiles.env")


if __name__ == "__main__":
    unittest.main()
