"""The source rules of the runners of the minimal form (``tests.fast.run_minimal``): no value can reach their records or their console, and no removal in them
takes a name but from the run registry through the shared cleaner. The runners are Git-ignored, so each case skips a runner that is not here."""

from __future__ import annotations

import ast
import contextlib
import io
import json
import os
import tempfile
import unittest
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts.process import TimeoutExpired
from scripts.stack.nessie import NessieClient
from scripts.stack.spark_slot import SLOT_NAME
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import local_secrets, run_data, run_minimal, run_registry
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner
from tests.fast.stand_in_data_cache import isolated
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_run_registry import Engine, made_by

SKIPPED = "the runners are Git-ignored and not in this checkout"
PILOTS = (
    "silver_patient_split",
    "catalog_proof",
    "retention_stack",
    "snapshot_retention",
    "bronze_host",
    "bronze_decode",
    "bronze_clinical_lab",
    "stack_replay",
    "stream_features",
    "stream_host",
    "signal_profile",
    "silver_hypotension",
    "silver_signals",
    "silver_cases",
    "gold_dimensions",
    "ingestion_check",
    "silver_labels",
    "silver_reconcile",
    "fixed_sample",
    "capacity_probe",
    "environment_plan",
    "state_bootstrap",
    "table_checks",
    "teardown_fixtures",
    "stack_groups",
    "secret_sinks",
    "ingestion_host",
    "stack_airbyte",
)
# The two console writes that the owner's console exception allows in the ingestion runner (``run_minimal.CONSOLE_EXCEPTIONS``), at lines 3 and 4.
CONSOLE_EXCEPTION = "import sys\n\nsys.stderr.write(token_line(token))\nsys.stderr.write(not_clean_notice(token, jobs, runs))\n"
# The older removals, which take a name that a listing or a reply gave.
OLD_REMOVALS = frozenset({"delete_reference", "remove_until_gone", "remove_project", "remove_labelled"})
REMOVING_WORDS = frozenset({"rm", "rmi", "down", "prune"})


def path_of(name: str) -> Path:
    return ROOT / "tests" / "e2e" / f"{name}.py"


def present() -> list[str]:
    return [name for name in PILOTS if path_of(name).is_file()]


def calls(tree: ast.AST) -> list[ast.Call]:
    return [node for node in ast.walk(tree) if isinstance(node, ast.Call)]


def old_removals(source: str) -> list[tuple[str, int]]:
    """Each call of an older removal, and each Docker command word that removes a resource, by line."""
    found: list[tuple[str, int]] = []
    for call in calls(ast.parse(source)):
        func = call.func
        name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else ""
        if name in OLD_REMOVALS:
            found.append((name, call.lineno))
        for argument in ast.walk(call):
            if isinstance(argument, ast.Constant) and argument.value in REMOVING_WORDS and name in ("docker", "compose", "compose_run", "run_command"):
                found.append((str(argument.value), call.lineno))
    return sorted(set(found), key=lambda item: (item[1], item[0]))


class Sources(unittest.TestCase):
    def test_a_pilot_is_here(self) -> None:
        if not present():
            self.skipTest("the runners are Git-ignored and not in this checkout")

    def test_no_pilot_can_put_a_value_into_its_record_or_on_the_console(self) -> None:
        for name in present():
            with self.subTest(runner=name):
                self.assertEqual([], run_minimal.source_problems(path_of(name).read_text(), runner=name))

    def test_the_ingestion_runner_s_console_exception_allows_exactly_its_two_calls(self) -> None:
        # Owner, Dec 4 2026 09:14 PST: "A". The ingestion runner may write its token line and its not-clean notice, which name the run token and the job
        # and run IDs, on the console; nothing else of it and nothing of another runner may write a computed console line.
        self.assertEqual([], run_minimal.source_problems(CONSOLE_EXCEPTION, runner="ingestion_host"))

    def test_each_near_miss_of_the_console_exception_still_fails(self) -> None:
        cases = {
            "a third computed write in the ingestion runner": (CONSOLE_EXCEPTION + "sys.stderr.write(f'{value}')\n", "ingestion_host", [5]),
            "the token line written twice": (CONSOLE_EXCEPTION + "sys.stderr.write(token_line(other))\n", "ingestion_host", [5]),
            "the token line with more text": ("import sys\nsys.stderr.write(token_line(token) + value)\n", "ingestion_host", [2]),
            "the notice on standard output": ("import sys\nsys.stdout.write(not_clean_notice(token, jobs, runs))\n", "ingestion_host", [2]),
            "the notice printed": ("print(not_clean_notice(token, jobs, runs))\n", "ingestion_host", [1]),
            "another function's text": ("import sys\nsys.stderr.write(other_line(token))\n", "ingestion_host", [2]),
            "both calls in another runner": (CONSOLE_EXCEPTION, "stream_host", [3, 4]),
            "both calls with no runner named": (CONSOLE_EXCEPTION, None, [3, 4]),
        }
        for name, (source, runner, lines) in cases.items():
            with self.subTest(name=name):
                self.assertEqual([("console_not_fixed", line) for line in lines], run_minimal.source_problems(source, runner=runner))

    def test_a_third_computed_console_write_in_the_real_ingestion_runner_fails(self) -> None:
        if not path_of("ingestion_host").is_file():
            self.skipTest(SKIPPED)
        source = path_of("ingestion_host").read_text()
        added = source + "\n\ndef extra(value: str) -> None:\n    sys.stderr.write(token_line(value))\n"
        self.assertEqual([("console_not_fixed", len(added.splitlines()))], run_minimal.source_problems(added, runner="ingestion_host"))

    def test_no_pilot_removes_anything_but_through_the_shared_cleaner(self) -> None:
        for name in present():
            with self.subTest(runner=name):
                self.assertEqual([], old_removals(path_of(name).read_text()))

    def test_every_pilot_slug_has_an_output_class(self) -> None:
        for name in present():
            tree = ast.parse(path_of(name).read_text())
            for call in calls(tree):
                if isinstance(call.func, ast.Name | ast.Attribute) and getattr(call.func, "id", getattr(call.func, "attr", "")) == "MinimalRecord":
                    slugs = [keyword.value.value for keyword in call.keywords if keyword.arg == "slug" and isinstance(keyword.value, ast.Constant)]
                    for slug in slugs:
                        with self.subTest(runner=name, slug=slug):
                            self.assertIn(slug, run_data.CLASSES)


# A text and a hash that stand for values that a service replied, built while the test runs so that no constant of a source holds them.
REPLIED = "".join(("763846", "271"))
HASH = "".join(("ab", "12")) * 16
HEAD = "c" * 64


def split_record(module: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug="silver_patient_split", rerun="none", sources=(Path(module.__file__),))


def split_run(case: unittest.TestCase, module: Any) -> Any:
    """A run of the patient split with a registry of its own and no stack yet."""
    run = module.Run.__new__(module.Run)
    run.record = split_record(module)
    run.registry = run_registry.Registry(Path(case.enterContext(tempfile.TemporaryDirectory())), "0a1b2c3d")
    run.named, run.entries, run.candidates = {}, {}, []
    return run


@unittest.skipUnless(path_of("silver_patient_split").is_file(), SKIPPED)
class Replies(unittest.TestCase):
    """The patient split runner takes a stand-in's reply only in its closed form, discards the stand-in's standard error and keeps nothing of either."""

    def call(self, reply: dict[str, Any]) -> tuple[int, dict[str, Any], list[str], run_minimal.MinimalRecord]:
        module = import_runner("silver_patient_split")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="pilot_reply_")))
        record = split_record(module)
        stack = module.Stack(root, "probe", root, record)
        commands: list[str] = []

        def launch(_: Any, command: list[str], __: float, on_start: Any = None) -> tuple[int, str, str]:
            if on_start is not None:
                on_start()
            commands.extend(command)
            return 0, "a line of the engine\nRESULT " + json.dumps(reply) + "\n", f"the test set holds {REPLIED} rows\n"

        with mock.patch.object(module, "launch_in_slot", side_effect=launch):
            stack.write_spec({})
            code, found, _, _ = stack.stand_in("append_case", "probe")
        return code, found, commands, record

    def test_the_whole_reply_is_taken_and_the_standard_error_is_discarded_inside_the_container(self) -> None:
        code, found, commands, record = self.call({"appended": 1})
        self.assertEqual((0, {"appended": 1}), (code, found))
        self.assertIn('exec python "$@" 2>/dev/null', commands)
        self.assertNotIn(REPLIED, json.dumps(asdict(record)))

    def test_a_reply_with_a_field_more_is_refused_with_one_fixed_failure_that_holds_nothing_of_it(self) -> None:
        code, found, _, record = self.call({"appended": 1, "test_rows": int(REPLIED)})
        self.assertEqual({}, found)
        self.assertNotEqual(0, code)
        self.assertNotIn(REPLIED, json.dumps(asdict(record)))
        self.assertEqual(["the reply of a job"], [item.case for item in record.observations])
        self.assertFalse(run_minimal.form_problem(record))


# One stand-in mode of each Silver runner of the minimal form, with the one reply that its closed form takes.
STAND_IN_MODES: dict[str, tuple[str, dict[str, Any]]] = {"silver_labels": ("held_flag", {"match": True}), "silver_reconcile": ("append_case", {"appended": 1})}


class SilverReplyForms(unittest.TestCase):
    """The labels and reconciliation runners take a stand-in's reply only in its closed form, discard the stand-in's standard error and keep nothing of
    either."""

    def call(self, name: str, reply: dict[str, Any]) -> tuple[int, dict[str, Any], list[str], run_minimal.MinimalRecord]:
        module = import_runner(name)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="pilot_silver_")))
        record = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=(Path(str(module.__file__)), Path(__file__)))
        stack = module.Stack(root, "probe", root, record)
        stack.watch = lambda done, stalled: None
        commands: list[str] = []

        def launch(_: Any, command: list[str], __: float, **___: Any) -> tuple[int, str, str]:
            commands.extend(command)
            return 0, "a line of the engine\nRESULT " + json.dumps(reply) + "\n", f"the test set holds {REPLIED} rows\n"

        with mock.patch.object(module, "launch_in_slot", side_effect=launch):
            stack.write_spec({})
            code, found, _, _ = stack.stand_in(STAND_IN_MODES[name][0], "probe")
        return code, found, commands, record

    def present_runners(self) -> list[str]:
        found = [name for name in STAND_IN_MODES if path_of(name).is_file()]
        if not found:
            self.skipTest(SKIPPED)
        return found

    def test_the_whole_reply_is_taken_and_the_standard_error_is_discarded_inside_the_container(self) -> None:
        for name in self.present_runners():
            with self.subTest(runner=name):
                reply = STAND_IN_MODES[name][1]
                code, found, commands, record = self.call(name, reply)
                self.assertEqual((0, reply), (code, found))
                self.assertIn('exec python "$@" 2>/dev/null', commands)
                self.assertNotIn(REPLIED, json.dumps(asdict(record)))

    def test_a_reply_with_a_field_more_is_refused_with_one_fixed_failure_that_holds_nothing_of_it(self) -> None:
        for name in self.present_runners():
            with self.subTest(runner=name):
                code, found, _, record = self.call(name, {**STAND_IN_MODES[name][1], "test_rows": int(REPLIED)})
                self.assertEqual({}, found)
                self.assertNotEqual(0, code)
                self.assertNotIn(REPLIED, json.dumps(asdict(record)))
                self.assertEqual(["the reply of a job"], [item.case for item in record.observations])
                self.assertFalse(run_minimal.form_problem(record))


class SplitCatalog:
    """The Nessie that the first build of the patient split reads: the heads, the snapshots and the history of the two commits."""

    def reference(self, name: str) -> SimpleNamespace:
        return SimpleNamespace(hash=HASH if name.startswith("p6_trunk") else HEAD, kind="BRANCH")

    def entries(self, name: str) -> list[str]:
        return ["silver.patient_split"]

    def pinned(self, name: str) -> SimpleNamespace:
        return SimpleNamespace(name=name, hash=self.reference(name).hash, kind="BRANCH")

    def content(self, at: Any, table: str) -> dict[str, Any]:
        return {"snapshotId": int(REPLIED)}

    def request(self, method: str, path: str, *_: Any, **__: Any) -> Any:
        namespace = "d" * 64
        top = {"parentCommitHash": namespace, "commitMeta": {"hash": HEAD}, "operations": [{"type": "PUT", "key": {"elements": ["silver", "patient_split"]}}]}
        below = {"parentCommitHash": HASH, "commitMeta": {"hash": namespace}, "operations": [{"type": "PUT", "key": {"elements": ["silver"]}}]}
        return {"logEntries": [top, below], "hasMore": False}


@unittest.skipUnless(path_of("silver_patient_split").is_file(), SKIPPED)
class FirstBuild(unittest.TestCase):
    """The first build compares each ID that the job reports with the catalog's and keeps only whether they are equal."""

    def build(self, **edits: Any) -> tuple[dict[str, Any], run_minimal.MinimalRecord]:
        module = import_runner("silver_patient_split")
        run = split_run(self, module)
        run.nessie = SplitCatalog()
        run.trunk = run.name("p6_trunk")
        result = {
            "branch_hash": HEAD,
            "snapshot_id": int(REPLIED),
            "source_snapshot_id": int(REPLIED),
            "base_hash": HASH,
            "checked_hash": HASH,
            "write_hash": HEAD,
            "rule_version": module.RULE_VERSION,
            "checks_run": module.CHECKS_FULL,
            "fixed_sample_cases_checked": 0,
            **edits,
        }
        run.stack = SimpleNamespace(split=lambda mode, branch, **_: (0, result, branch, 1.0), spark_containers=lambda: [])
        with (
            mock.patch.object(module, "wrote", lambda _: True),
            mock.patch.object(module, "all_passed", lambda *_: True),
            mock.patch.object(module, "no_removed_fields", lambda _: True),
        ):
            return run.first_build(), run.record

    def test_a_build_that_the_catalog_confirms_passes_and_saves_no_hash_snapshot_id_or_name(self) -> None:
        built, record = self.build()
        self.assertTrue(built)
        self.assertTrue(all(item.passed for item in record.observations), [item.observed for item in record.observations])
        kept = json.dumps(asdict(record))
        for value in (REPLIED, HASH, HEAD, built["branch"], "0a1b2c3d"):
            self.assertNotIn(value, kept)
        self.assertFalse(run_minimal.form_problem(record))

    def test_an_id_that_the_catalog_does_not_hold_fails_and_gives_no_build(self) -> None:
        for field, value in (("snapshot_id", 5), ("write_hash", "e" * 64), ("base_hash", "e" * 64)):
            with self.subTest(field=field):
                built, record = self.build(**{field: value})
                self.assertEqual({}, built)
                self.assertFalse(all(item.passed for item in record.observations))


@unittest.skipUnless(path_of("silver_patient_split").is_file(), SKIPPED)
class StalledSteps(unittest.TestCase):
    def test_a_stalled_build_is_run_again_on_a_new_registered_branch_and_deletes_nothing(self) -> None:
        module = import_runner("silver_patient_split")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="pilot_stall_")))
        run = split_run(self, module)
        (root / "data").mkdir()
        run.stack = module.Stack(root, "probe", root / "data", run.record)
        asked: list[str] = []

        def launch(_: Any, command: list[str], __: float, on_start: Any = None) -> tuple[int, str, str]:
            if on_start is not None:
                on_start()
            asked.append(command[command.index("--branch") + 1])
            if len(asked) == 1:
                raise TimeoutExpired(command[:1], 1)
            return 2, "", ""

        with mock.patch.object(module, "launch_in_slot", side_effect=launch), mock.patch.object(module, "require_no_job", lambda _: None):
            code, _, branch, _ = run.split("build", "split")
        self.assertEqual((2, ["split_0a1b2c3d", "split_0a1b2c3d_2"], "split_0a1b2c3d_2"), (code, asked, branch))
        self.assertEqual(asked, [entry.name for entry in run.registry.entries("branch")])
        self.assertTrue(run.stack.stalled)


@unittest.skipUnless(path_of("silver_patient_split").is_file(), SKIPPED)
class SplitMain(unittest.TestCase):
    """``main`` of the patient split with its container run stood in: what it saves, and what it refuses to start."""

    def main(self, read: Any = None) -> tuple[int, Path, list[str]]:
        module = import_runner("silver_patient_split")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="pilot_main_")))
        ran: list[str] = []
        # The run's table comes from the data cache: a cache in a new folder, never the owner's folder or the publisher.
        isolated(self)
        self.enterContext(
            mock.patch.dict(os.environ, {key: value for key, value in os.environ.items() if key not in ("CLINICAL_CSV", "VITALDB_DATA_CACHE")}, clear=True)
        )

        def run_local(run: run_minimal.MinimalRun, *_: Any) -> None:
            ran.append("run_local")
            run.record.check("preflight", "setup", "the Docker daemon answers and holds the memory limits of the three services plus the host reserve", True)

        with (
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "run_local", run_local),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(module, "read_candidates", read or module.read_candidates),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        return code, folder, ran

    def test_a_clean_run_saves_its_record_its_log_and_the_copy_of_its_script_only(self) -> None:
        code, folder, _ = self.main()
        self.assertEqual(0, code, (folder / "record.json").read_text())
        names = {path.name for path in folder.iterdir()}
        self.assertEqual({"record.json", "retention.json", "log.txt", "silver_patient_split.py.txt", "registry.jsonl", "journal.jsonl"}, names)
        record = json.loads((folder / "record.json").read_text())
        self.assertEqual(("pass", run_minimal.CLEAN), (record["outcome"], record["cleanup"]))

    def test_a_candidate_list_that_cannot_be_read_fails_the_run_and_starts_nothing(self) -> None:
        def unreadable(_: Path) -> Any:
            raise OSError("unreadable")

        code, folder, ran = self.main(unreadable)
        record = json.loads((folder / "record.json").read_text())
        self.assertEqual((1, []), (code, ran))
        self.assertNotEqual("pass", record["outcome"])


@unittest.skipUnless(path_of("silver_patient_split").is_file(), SKIPPED)
class RegisteredVolumes(unittest.TestCase):
    def test_the_patient_split_registers_each_named_volume_that_its_services_declare(self) -> None:
        module = import_runner("silver_patient_split")
        declared: set[str] = set()
        for service in module.SCRATCH_SERVICES:
            declared |= set(yaml.safe_load((ROOT / "compose" / "services" / f"{service}.yml").read_text()).get("volumes") or {})
        self.assertEqual(declared, set(module.VOLUMES))


# The volumes that only a one-off of a Spark service mounts: no ``up`` of the patient split makes them.
LAZY = ("_spark_silver_scratch", "_workload_access_silver")


@unittest.skipUnless(path_of("silver_patient_split").is_file(), SKIPPED)
class SplitLocalRun(unittest.TestCase):
    """``main`` of the patient split with Docker stood in, up to the first service: each resource is in the registry before the command that makes it, and the
    teardown asks the engine about each of them by its exact name and reads back by the run's labels."""

    # The run's token, and the Nessie container of its project: PostgreSQL's ``up`` does not make it.
    RUN_HEX = "0a1b2c3d"
    NESSIE = ("container", f"p6-split-{RUN_HEX}-nessie-1")
    NESSIE_LABEL = f"{run_registry.COMPOSE_LABEL}=p6-split-{RUN_HEX}"

    def left(self) -> dict[tuple[str, str], dict[str, str]]:
        """What the stand-in engine holds after the run, but the image tags: a run removes none (owner decision B), so they stay."""
        return {key: labels for key, labels in self.held.held.items() if key[0] != "image"}

    def drive(
        self, refused: Callable[[list[str]], bool], lazy: tuple[str, ...] = (), *, there: bool = False, appears: bool = False
    ) -> tuple[int, Path, list[list[str]], list[str], list[list[str]]]:
        """``main`` with each command that ``refused`` names answering exit 1: the exit code, the run folder, every command, the names that a create gave before
        the registry held them and the commands that the cleaner asked."""
        module = import_runner("silver_patient_split")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="pilot_local_")))
        private_tempdir(self)
        table = root / "clinical_data.csv"
        table.write_text("caseid,subjectid\n")
        (root / "compose").symlink_to(ROOT / "compose")
        self.runs_root = root / "runs"
        asked: list[list[str]] = []
        unregistered: list[str] = []
        commands: list[list[str]] = []

        def registered() -> set[str]:
            (path,) = (root / "runs").glob("*/registry.jsonl")
            return {line["name"] for line in map(json.loads, path.read_text().splitlines()) if line["event"] == "add"}

        def make(words: list[str]) -> None:
            """Note each name that a create command gives, which must be registered by then."""
            commands.append(words)
            names = [words[words.index(flag) + 1] for flag in ("--name", "--tag") if flag in words and words[words.index(flag) + 1] != SLOT_NAME]
            names += [words[-1]] if words[:2] == ["volume", "create"] else []
            if "--project-name" in words and "up" in words:
                names.append(f"{words[words.index('--project-name') + 1]}-{words[-1]}-1")
            unregistered.extend(name for name in names if name not in registered())

        self.held = Engine()
        if there:
            self.held.add(*self.NESSIE, self.NESSIE_LABEL)

        def answer(words: list[str]) -> int:
            launched()
            make(words)
            failing = refused(words)
            made_by(self.held, words, root / "runs", failing, lazy)
            if appears and "up" in words:
                self.held.add(*self.NESSIE, self.NESSIE_LABEL)
            return 1 if failing else 0

        def stack_run(_: Any, args: list[str], timeout: float = 0, stdin: str | None = None) -> tuple[int, str, str]:
            return answer(args[1:]), "", ""

        def command(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            if arguments[1:2] == ["inspect"] or arguments[:2] == ["ps", "--all"]:
                # The read of a one-off's name before its launch, through the runner's own launcher: the engine answers it.
                code, out = self.held(arguments)
                return SimpleNamespace(returncode=code, stdout=out, stderr="")
            return SimpleNamespace(returncode=answer(arguments), stdout="", stderr="")

        def engine(words: list[str]) -> tuple[int, str]:
            asked.append(words)
            return self.held(words)

        with (
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: self.RUN_HEX)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(module, "preflight", lambda *_: True),
            mock.patch.object(module, "free_port", lambda taken: 55001 + len(taken)),
            mock.patch.object(module, "run_command", command),
            mock.patch.object(module.Stack, "run", stack_run),
            mock.patch.object(run_registry, "local_docker", lambda _: engine),
            # The run's scratch folders under the test's own root: a folder that a run keeps (rule M4.1(d)) is no other test's.
            mock.patch.object(tempfile, "tempdir", str(root)),
            # The stand-in engine gives no owner (no root, no engine): the host's read of the owners is proved in test_local_secrets.
            mock.patch.object(local_secrets.LocalSecrets, "differing", lambda _: []),
            mock.patch.object(local_secrets, "image_volumes", lambda *_: []),
            mock.patch.dict("os.environ", {"CLINICAL_CSV": str(table)}),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        return code, folder, commands, unregistered, asked

    def test_a_refused_volume_create_is_followed_by_no_command_that_names_the_volume(self) -> None:
        _, folder, commands, _, _ = self.drive(lambda words: words[:2] == ["volume", "create"])
        (created,) = [words for words in commands if words[:2] == ["volume", "create"]]
        self.assertEqual([], [words for words in commands if any(word.startswith(f"{created[-1]}:") for word in words)])
        self.assertEqual([], [words for words in commands if "up" in words])
        record = json.loads((folder / "record.json").read_text())
        # No ``up`` ran after the create that failed, so the project's entries are unresolved and the record names their kinds.
        self.assertEqual(("fail", run_minimal.LEFT), (record["outcome"], record["cleanup"]))
        self.assertIn(run_minimal.UNRESOLVED["volume"], [item["case"] for item in record["observations"] if not item["passed"]])

    def test_what_only_a_spark_one_off_of_the_cases_makes_is_proved_after_them_and_removed(self) -> None:
        for sends in (True, False):
            with self.subTest(sends=sends):
                made: list[tuple[str, str]] = []

                def cases(run: Any, sends: bool = sends, made: list[tuple[str, str]] = made) -> None:
                    """The cases stood in: a Spark one-off, when ``sends``, and then the volumes that no ``up`` made are there."""
                    if sends:
                        run.stack.job(["-m", "spark.jobs.patient_split", "probe"])
                    (path,) = self.runs_root.glob(f"*/{run_registry.REGISTRY_FILE}")
                    for line in run_registry.read_lines(path):
                        if line["event"] == "add" and line["kind"] == "volume" and any(word in line["name"] for word in LAZY):
                            self.held.add("volume", line["name"], line["label"])
                            made.append(("volume", line["name"]))

                module = import_runner("silver_patient_split")
                with mock.patch.object(module, "cases", cases), mock.patch.object(NessieClient, "initialise", lambda *_: True):
                    # The one-off that is sent fails, as one that makes its volumes and then does nothing more can.
                    code, folder, _, _, _ = self.drive(lambda words: "--no-deps" in words, lazy=LAZY)
                record = json.loads((folder / "record.json").read_text())
                self.assertTrue(made)
                if sends:
                    self.assertEqual((0, "pass", run_minimal.CLEAN), (code, record["outcome"], record["cleanup"]), record["observations"])
                    self.assertEqual({}, self.left())
                else:
                    self.assertEqual((1, "fail", run_minimal.LEFT), (code, record["outcome"], record["cleanup"]), record["observations"])
                    self.assertEqual(set(made), set(self.left()), "a volume that no sent command could have made was claimed")

    def test_every_resource_is_registered_before_its_command_and_what_was_made_is_removed(self) -> None:
        code, folder, _, unregistered, asked = self.drive(lambda words: "up" in words)
        record = json.loads((folder / "record.json").read_text())
        self.assertEqual([], unregistered)
        # PostgreSQL's ``up`` failed: what it made is removed, and what no command that was sent could have made stays unresolved.
        self.assertEqual((1, "fail", run_minimal.LEFT), (code, record["outcome"], record["cleanup"]))
        failures = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual("first start", failures[0])
        self.assertLessEqual({run_minimal.UNRESOLVED["container"], run_minimal.UNRESOLVED["volume"]}, set(failures))
        inspected = {words[-1] for words in asked if words[1:2] == ["inspect"]}
        entries = run_registry.Registry.load(folder / "registry.jsonl")
        owned = {entry.name for entry in entries.entries(*run_registry.REMOVED_DOCKER_KINDS) if entries.owns(entry)}
        # Rule M4.1(d): beside the owned names, the cleaner reads each other registered container by its exact name before the run's folder goes.
        others = {entry.name for entry in entries.entries("container") if not entries.owns(entry)}
        self.assertEqual((owned, set()), (inspected - others, inspected - owned - others))
        self.assertEqual({}, self.left(), "what the stand-in engine holds after the run")
        self.assertEqual([], [words for words in asked if words[:2] == ["image", "rm"] or "rmi" in words], "a command removed an image tag")
        self.assertEqual({"image"}, {kind for kind, _ in self.held.held}, "the run's image tag stays")
        self.assertEqual([], [entry.name for entry in entries.entries("folder") if Path(entry.name).exists()])
        self.assertIn(f"{run_registry.RUN_LABEL}={entries.run}", [entry.label for entry in entries.entries("image")])

    def test_a_resource_of_the_run_s_names_that_is_there_before_the_start_refuses_the_run_and_nothing_is_removed(self) -> None:
        code, folder, commands, _, asked = self.drive(lambda words: "up" in words, there=True)
        record = json.loads((folder / "record.json").read_text())
        self.assertEqual({self.NESSIE}, set(self.left()), "a resource that was there before the run was removed")
        self.assertEqual([], [words for words in asked if words[0] in ("rm", "stop") or words[1:2] == ["rm"]])
        self.assertEqual([], [words for words in commands if words[:1] in (["build"], ["run"]) or words[:2] == ["volume", "create"] or "up" in words])
        failures = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual((1, "fail", [run_minimal.NAMES_CASE]), (code, record["outcome"], failures))
        self.assertEqual([], run_registry.Registry.load(folder / "registry.jsonl").entries(*run_registry.DOCKER_KINDS))

    def test_a_container_that_no_sent_command_could_have_made_is_never_claimed(self) -> None:
        _, folder, _, _, asked = self.drive(lambda words: "up" in words, appears=True)
        self.assertIn(self.NESSIE, set(self.left()), "a container that no sent command could have made was claimed and removed")
        self.assertEqual([], [words for words in asked if words[0] in ("rm", "stop") and words[-1] == self.NESSIE[1]])
        # Rule M4.2: that registered container is there, so the run's volumes stay, and nothing but they and it remains.
        kept = {("volume", f"p6-split-{self.RUN_HEX}_{volume}") for volume in ("lake_warehouse", "postgres_data")}
        # A run removes no image tag (owner decision B), so its tag is there too.
        self.assertEqual({self.NESSIE, *kept, ("image", f"surgical-risk-spark:p6-split-{self.RUN_HEX}")}, set(self.held.held))
        self.assertEqual([], [words for words in asked if words[:2] == ["volume", "rm"]])
        entries = run_registry.Registry.load(folder / "registry.jsonl")
        (entry,) = [entry for entry in entries.entries("container") if entry.name == self.NESSIE[1]]
        self.assertFalse(entries.owns(entry))


if __name__ == "__main__":
    unittest.main()
