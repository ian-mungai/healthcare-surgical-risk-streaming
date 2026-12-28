"""Rule M4.1 (lead, Dec 5 2026) and the review of design M4's first slice: one Docker daemon per run, cleanup only after every launch settled, a fresh name
for every new creation, a run's own data removed only after its containers read absent, and the reads that decide a stop or a kept name.

Each case is offline: Docker is a stand-in engine or a stub of the runner's launcher, so no case needs Docker, a host or AWS. Every value is synthetic.
"""

from __future__ import annotations

import ast
import json
import os
import re
import shutil
import tempfile
import threading
import unittest
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

import yaml

from scripts.process import CompletedProcess, TimeoutExpired, run_command
from scripts.stack import spark_slot
from tests.fast import (
    admitted_launch,
    compose_model,
    data_cache,
    launch_scan,
    local_secrets,
    proven_gate,
    run_minimal,
    run_registry,
    run_save,
    slot_teardown,
    test_launch_names,
)
from tests.fast.gate_stand_in import bare
from tests.fast.runner_import import import_runner
from tests.fast.runner_import import present as runner_present
from tests.fast.test_run_registry import Catalog, Engine, Kube
from tests.fast.test_typed_one_off import OWNER, World, declared_services, model_of
from tests.slow.test_runner_deployed_faults import identity_of, inspection

RUN = "a1b2c3"
WARNING = "synthetic incomplete reply\n"
HOST = "unix:///synthetic/selected.sock"
# The runners of ``tests/e2e`` outside the minimal form, whose local Docker command needs no run's target, with the reason.
NO_RUN = {"silver_reconcile_sql_smoke": "it keeps no run registry and writes no run record (a recorded exception): one container on synthetic rows"}


# The phase 2 runners whose own Compose project is registered from its Compose files (``run_registry.register_project``).
PROJECT_RUNNERS = (
    "stack_dagster",
    "stack_jobs_records",
    "stack_kafka",
    "stack_monitoring",
    "stack_nessie",
    "stack_openbao",
    "stack_postgres",
    "stack_replay",
    "stream_features",
    "stream_host",
)


def selected() -> Any:
    """The run's one Docker target, as the registry resolved it (rule M4.1(a))."""
    return run_registry.RunContext.resolve({"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "DOCKER_HOST": HOST})


class Base(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m4_rules_")))
        self.registry = run_registry.Registry(self.root, RUN)
        self.engine = Engine()

    def read(self, words: list[str]) -> tuple[int, str, str]:
        return (*self.engine(words), "")


class OneDaemon(Base):
    """Rule M4.1(a): the run resolves its Docker target once, and the deploy, the reads before a launch, the cleanup and the read-back all get that same
    target explicitly; a later change of this process's environment reaches none of them."""

    def routed(self, env: dict[str, str] | None) -> str:
        return (os.environ if env is None else env).get("DOCKER_HOST", "default")

    def test_the_joined_stack_deploys_reads_and_cleans_on_the_one_resolved_daemon(self) -> None:
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", selected()))
        joined = import_runner("stack_joined")
        stack = joined.Run.__new__(joined.Run)
        stack.scratch, stack.address = self.root, "127.0.0.1"
        stack.variables, stack.environment = {}, {"HOME": str(self.root)}
        stack.run = SimpleNamespace(registry=self.registry)
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-joined"))
        stack.compose_entries = [entry]
        other = Engine()
        routed: list[str] = []

        def command(program: str, words: list[str], *, env: dict[str, str] | None = None, **_: Any) -> CompletedProcess[str]:
            daemon = self.routed(env)
            routed.append(daemon)
            target = self.engine if daemon == HOST else other
            if program.endswith("ansible-playbook"):
                target.add("container", entry.name, entry.label)
                return CompletedProcess(words, 0, "", "")
            return CompletedProcess(words, *target(words), "")

        with (
            mock.patch.object(run_registry, "CONTEXT", selected()),
            mock.patch.dict(os.environ, {"DOCKER_HOST": "unix:///synthetic/changed.sock"}),
            mock.patch.object(joined, "run_command", command),
            mock.patch.object(proven_gate, "run_command", command),
        ):
            self.assertEqual(0, stack.deploy("synthetic", steps=[""])[0])
            cleaner = joined.cleaner_of(stack.run)
            self.assertTrue(cleaner.remove(entry))
            self.assertTrue(cleaner.read_back())
        self.assertEqual({HOST}, set(routed))
        self.assertEqual({}, other.held)

    def test_secret_sinks_deploys_reads_and_cleans_on_the_one_resolved_daemon(self) -> None:
        sinks = import_runner("secret_sinks")
        record = run_minimal.MinimalRecord(feature="synthetic", slug="secret_sinks", rerun="none", sources=())
        run = SimpleNamespace(registry=self.registry, token=RUN, record=record, log=[])
        other = Engine()
        routed: list[str] = []

        def command(program: str, words: list[str], *, env: dict[str, str] | None = None, **_: Any) -> CompletedProcess[str]:
            daemon = self.routed(env)
            routed.append(daemon)
            engine = self.engine if daemon == HOST else other
            if program.endswith("ansible-playbook"):
                config = Path(words[words.index("--extra-vars") + 1].removeprefix("@"))
                project = json.loads(config.read_text())["compose_stack_project"]
                engine.add("container", f"{project}-postgres-1", f"{run_registry.COMPOSE_LABEL}={project}")
                return CompletedProcess(words, 2, "", "")
            if words[:1] == ["info"]:
                return CompletedProcess(words, 0, f"{10**12}\n", "")
            if words[:2] == ["image", "inspect"]:
                return CompletedProcess(words, 0, "null\n" if "Volumes" in words[3] else f"sha256:{'c3' * 32}\n", "")
            if words[:1] == ["run"]:
                # The one-off that gives the secret files: it removes itself, and test_local_secrets proves the read of the owners.
                return CompletedProcess(words, 0, "", "")
            return CompletedProcess(words, *engine(words), "")

        stacks: list[Any] = []
        with (
            mock.patch.object(run_registry, "CONTEXT", selected()),
            mock.patch.dict(os.environ, {"DOCKER_HOST": "unix:///synthetic/changed.sock"}),
            mock.patch.object(sinks, "run_command", command),
            mock.patch.object(sinks, "free_ports", return_value=[24001, 24002, 24003, 24004]),
            mock.patch.object(tempfile, "tempdir", str(self.root)),
            mock.patch.object(sinks, "inventory_case"),
            mock.patch.object(proven_gate, "run_command", command),
            mock.patch.object(local_secrets.LocalSecrets, "differing", lambda _: []),
        ):
            sinks.run_local(run, stacks)
            cleaner = sinks.sinks_cleaner(stacks[0], self.registry)
            # The runner's own order: its containers first, so its folder goes after they read absent (rule M4.1(d)).
            for kind in sinks.LOCAL_REMOVAL_ORDER:
                for entry in self.registry.entries(kind):
                    cleaner.remove(entry)
            self.assertTrue(cleaner.read_back())
        self.assertEqual({HOST}, set(routed))
        self.assertEqual({}, other.held)

    def test_each_local_docker_command_of_a_runner_on_the_one_launch_path_names_the_run_s_target(self) -> None:
        # A command with no environment of its own inherits the process's, which a step can change: each one names the run's target (``docker_env``).
        missing = []
        for path in sorted(test_launch_names.E2E.glob("*.py")):
            if path.stem in test_launch_names.NOT_MIGRATED or path.stem in NO_RUN:
                continue
            for node in ast.walk(ast.parse(path.read_text())):
                if not isinstance(node, ast.Call) or not node.args or not isinstance(node.args[0], ast.Constant) or node.args[0].value != "docker":
                    continue
                called = node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id if isinstance(node.func, ast.Name) else ""
                if called.endswith("run_command") and not any(keyword.arg == "env" for keyword in node.keywords):
                    missing.append(f"{path.stem}:{node.lineno}")
        self.assertEqual([], missing)

    def test_the_shared_readers_give_the_resolved_target_and_drop_another_one(self) -> None:
        seen: list[dict[str, str] | None] = []

        def command(program: str, words: list[str], *, env: dict[str, str] | None = None, **_: Any) -> CompletedProcess[str]:
            seen.append(env)
            return CompletedProcess(words, 0, "", "")

        with (
            mock.patch.object(run_registry, "CONTEXT", selected()),
            mock.patch.dict(os.environ, {"DOCKER_HOST": "unix:///synthetic/changed.sock", "DOCKER_CONTEXT": "synthetic-other"}),
            mock.patch.object(proven_gate, "run_command", command),
        ):
            run_registry.local_docker(5)(["ps"])
            run_registry.local_reader(5)(["ps"])
            run_registry.command_reader(command, 5)(["ps"])
            deploy = run_registry.docker_env({"PATH": "/usr/bin", "DOCKER_HOST": "unix:///synthetic/stale.sock"})
        for env in [*seen, deploy]:
            self.assertEqual(HOST, (env or {}).get("DOCKER_HOST"))
            self.assertNotIn("DOCKER_CONTEXT", env or {})


class TrackedRunnersOnly(unittest.TestCase):
    """The three gates that read the Git-ignored runners, run on a folder of runners: they hold in a checkout of the tracked files only, and a runner that is
    there is still checked (the dependency gate's rule: a runner file is judged only when it is present)."""

    SOURCES = (
        "test_each_listed_runner_and_line_is_still_flagged",
        "test_only_the_listed_runners_launch_again_under_an_earlier_name",
        "test_the_start_hook_serves_only_the_listed_changes_that_are_no_docker_names",
    )

    def gate_in(self, gate: unittest.TestCase, runners: dict[str, str]) -> unittest.TestResult:
        """``gate`` run on a folder that holds the four tracked runners, which every checkout has, and ``runners`` (name and source)."""
        target = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m42_tracked_")))
        for name in ("__init__", "commit_guards", "deadline", "run_record"):
            shutil.copyfile(test_launch_names.E2E / f"{name}.py", target / f"{name}.py")
        for name, source in runners.items():
            (target / f"{name}.py").write_text(source)
        result = unittest.TestResult()
        with mock.patch.object(test_launch_names, "E2E", target):
            gate.run(result)
        return result

    def test_the_runner_source_gates_hold_in_a_checkout_of_the_tracked_runners_only(self) -> None:
        for name in self.SOURCES:
            with self.subTest(gate=name):
                result = self.gate_in(test_launch_names.RunnerSources(name), {})
                self.assertEqual(([], [], 1), (result.failures, result.errors, result.testsRun))

    def test_each_runner_source_gate_still_judges_a_runner_that_is_there(self) -> None:
        stale = {
            "test_each_listed_runner_and_line_is_still_flagged": {"deployed_faults": "TRINO_RECREATE = ()\n"},
            "test_only_the_listed_runners_launch_again_under_an_earlier_name": {next(iter(test_launch_names.SAME_NAME_AGAIN)): "pass\n"},
            "test_the_start_hook_serves_only_the_listed_changes_that_are_no_docker_names": {
                next(stem for stem in sorted(test_launch_names.CHANGE_AT_START) if stem not in test_launch_names.NOT_MIGRATED): "pass\n"
            },
        }
        for name, runners in stale.items():
            with self.subTest(gate=name):
                result = self.gate_in(test_launch_names.RunnerSources(name), runners)
                self.assertEqual((1, 0), (len(result.failures), len(result.errors)))


class SettledFirst(Base):
    """Rule M4.1(b, c): the cleanup starts only after every launch settled; a wait that expires seals the registry, records the open launches as possibly
    left behind and removes nothing whose launch is open; nothing launches after the seal, and a name that the cleanup removed is never launched again."""

    def test_a_cleanup_while_a_launch_is_open_removes_nothing_of_it_and_records_it_left(self) -> None:
        record = run_minimal.MinimalRecord(feature="synthetic", slug="capacity_sampler", rerun="none", sources=())
        state = run_minimal.MinimalRun(record, self.root / "runs", token=RUN)
        state.start()
        entry = state.registry.add("container", run_registry.launch_name(state.registry, "synthetic-pending"))
        halfway, finish = threading.Event(), threading.Event()

        def send() -> None:
            halfway.set()
            if finish.wait(5):
                self.engine.add("container", entry.name, entry.label)

        worker = threading.Thread(target=admitted_launch.launch, args=(state.registry, self.read, [entry], send))
        worker.start()
        try:
            self.assertTrue(halfway.wait(5))
            cleaner = run_registry.Cleaner(state.registry, self.engine)
            after: list[bool] = []

            def teardown(steps: run_minimal.Teardown) -> None:
                run_minimal.remove_registered(steps, cleaner, ("container",))
                with self.assertRaises(run_registry.RegistrySealed):
                    admitted_launch.launch(state.registry, self.read, [entry], lambda: after.append(True))

            with (
                run_save.stop_rule() as controller,
                mock.patch.object(run_minimal, "SETTLE_SECONDS", 0.01),
                mock.patch.object(run_minimal, "save", return_value=1),
            ):
                run_minimal.finalize(controller, state, teardown, cleaner.read_back, lambda: False)
            self.assertEqual(([], []), (self.engine.removed(), after))
            self.assertEqual(run_minimal.LEFT, record.cleanup)
            self.assertIn(run_minimal.UNRESOLVED["container"], [observation.case for observation in record.observations])
        finally:
            finish.set()
            worker.join(5)
        self.assertFalse(worker.is_alive())

    def test_nothing_launches_after_the_seal_even_under_a_name_marked_free(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
        sent: list[str] = []
        admitted_launch.launch(self.registry, self.read, [entry], lambda: sent.append(entry.name))
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            admitted_launch.launch(self.registry, self.read, [entry], lambda: sent.append(entry.name))
        self.assertEqual([entry.name], sent)

    def test_a_name_that_the_cleanup_removed_is_never_launched_again(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
        sent: list[str] = []

        def send() -> None:
            sent.append(entry.name)
            self.engine.add("container", entry.name, entry.label)

        admitted_launch.launch(self.registry, self.read, [entry], send)
        self.assertTrue(run_registry.Cleaner(self.registry, self.engine).remove(entry))
        with self.assertRaises(admitted_launch.NameSpent):
            admitted_launch.launch(self.registry, self.read, [entry], send)
        self.assertEqual([entry.name], sent)
        self.assertNotIn(("container", entry.name), self.engine.held)

    def test_caddy_s_bounded_start_launches_a_fresh_project_read_free_again(self) -> None:
        caddy = import_runner("stack_caddy")
        local = caddy.LocalRun(SimpleNamespace(token=RUN, registry=self.registry))
        local.register_project()
        first = local.caddy
        reads: list[list[str]] = []
        sends: list[str] = []

        def reader(words: list[str]) -> tuple[int, str, str]:
            reads.append(words)
            return self.read(words)

        def send(*words: str, **_: Any) -> tuple[int, str]:
            entry = cast(run_registry.Entry, local.caddy)
            sends.append(entry.name)
            self.engine.add("container", entry.name, entry.label)
            return 0, ""

        local.reader = lambda: reader
        stack = SimpleNamespace(compose_run=send)
        caddy.up(stack, local, "--wait")
        self.assertTrue(run_registry.Cleaner(self.registry, self.engine).remove(cast(run_registry.Entry, first)))
        with self.assertRaises(admitted_launch.NameSpent):
            caddy.up(stack, local, "--wait")
        before = len(reads)
        local.renew()
        caddy.up(stack, local, "--wait")
        self.assertNotEqual(cast(run_registry.Entry, first).name, cast(run_registry.Entry, local.caddy).name)
        self.assertGreater(len(reads), before)
        self.assertEqual([cast(run_registry.Entry, first).name, cast(run_registry.Entry, local.caddy).name], sends)


class OwnDataLast(Base):
    """Rule M4.1(d): the run's folder and branches go only after every registered container read absent by a whole, clean exact-name read; a blank
    inventory with a diagnostic is unclear."""

    def test_a_blank_inventory_with_a_diagnostic_is_no_listing(self) -> None:
        bronze = import_runner("bronze_host")
        self.assertIsNone(bronze.container_listing(0, "\n", WARNING))
        self.assertEqual([], bronze.container_listing(0, "", ""))

    def test_the_bronze_folder_stays_while_a_container_of_the_run_still_reads_there(self) -> None:
        bronze = import_runner("bronze_host")
        stack = bronze.HostStack.__new__(bronze.HostStack)
        stack.registry, stack.suffix = self.registry, RUN
        stack.pending, stack.ended = {}, {}
        stack.settle_until = None
        stack.folder = f"{bronze.REMOTE_ROOT}/{bronze.PREFIX}_{RUN}"
        name = run_registry.launch_name(self.registry, "synthetic-replay")
        entry = self.registry.add("container", name)
        admitted_launch.launch(self.registry, self.read, [entry], lambda: self.engine.add("container", name, entry.label))
        stack.launched = [name]
        removed_folder: list[str] = []

        def remote(words: list[str], **_: Any) -> tuple[int, str, str]:
            if words[:3] == ["docker", "ps", "-a"]:
                return 0, "", ""
            if words[:2] == ["rm", "-rf"]:
                removed_folder.append(words[-1])
                return 0, "", ""
            if words[:2] == ["sh", "-c"]:
                return 0, "present\n", ""
            self.fail("an unexpected synthetic remote command")

        def docker(*words: str, **_: Any) -> tuple[int, str, str]:
            # A removal that answers 0 but leaves the container: only a later read of its exact name tells.
            return (0, "", "") if words[0] == "rm" else self.read(list(words))

        stack.target = SimpleNamespace(run=remote)
        stack.docker_split = docker
        self.registry.created(self.registry.add("folder", stack.folder))
        run = bronze.HostRun(stack, None, SimpleNamespace(), self.registry, None, None)
        self.assertFalse(bronze.stop_containers(run))
        self.assertFalse(bronze.remove_folder(run))
        self.assertEqual([], removed_folder)

    def run_data(self) -> tuple[run_registry.Entry, Path, run_registry.Entry, Catalog]:
        """A launched container of the run, a folder of its inputs and a branch at a confirmed hash."""
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-reader"))
        admitted_launch.launch(self.registry, self.read, [entry], lambda: self.engine.add("container", entry.name, entry.label))
        inputs = run_registry.scratch_folder(self.registry, "inputs", within=self.root)
        catalog = Catalog()
        branch = self.registry.add("branch", f"synthetic_{RUN}")
        self.registry.confirm(branch, "1" * 64)
        catalog.held[branch.name] = ("BRANCH", "1" * 64)
        return entry, inputs, branch, catalog

    def test_the_shared_cleaner_removes_the_run_s_own_data_only_after_each_container_reads_absent(self) -> None:
        entry, inputs, branch, catalog = self.run_data()
        (folder,) = self.registry.entries("folder")
        cleaner = run_registry.Cleaner(self.registry, self.engine, nessie=catalog)
        # A removal that fails leaves the container: its inputs and its branch stay.
        self.engine.removal_code = 1
        self.assertEqual((False, False, False), (cleaner.remove(entry), cleaner.remove(folder), cleaner.remove(branch)))
        self.assertEqual((True, []), (inputs.is_dir(), catalog.deleted))
        self.engine.removal_code = 0
        self.assertEqual((True, True, True), (cleaner.remove(entry), cleaner.remove(folder), cleaner.remove(branch)))
        self.assertEqual((False, [(branch.name, "1" * 64)]), (inputs.exists(), catalog.deleted))

    def test_an_unclear_read_or_an_open_launch_of_a_container_keeps_the_run_s_own_data(self) -> None:
        entry, inputs, branch, catalog = self.run_data()
        (folder,) = self.registry.entries("folder")
        self.engine.held.pop(("container", entry.name))
        warned = run_registry.Cleaner(self.registry, run_registry.TwoStreams(lambda words, *_: (*self.engine(words), WARNING)), nessie=catalog)
        self.assertEqual((False, False), (warned.remove(folder), warned.remove(branch)))
        later = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-later"))
        with self.registry.launching([later]):
            cleaner = run_registry.Cleaner(self.registry, self.engine, nessie=catalog)
            self.assertEqual((False, False), (cleaner.remove(folder), cleaner.remove(branch)))
        self.assertEqual((True, []), (inputs.is_dir(), catalog.deleted))

    def test_a_container_read_absent_before_its_launch_is_read_again_before_later_data_goes(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-later"))
        run_registry.scratch_folder(self.registry, "first", within=self.root)
        second = run_registry.scratch_folder(self.registry, "second", within=self.root)
        folders = self.registry.entries("folder")
        cleaner = run_registry.Cleaner(self.registry, self.engine)
        # A folder that goes in the middle of the run, before the container's launch: the container's name reads absent then.
        self.assertTrue(cleaner.remove(folders[0]))
        admitted_launch.launch(self.registry, self.read, [entry], lambda: self.engine.add("container", entry.name, entry.label))
        self.assertFalse(cleaner.remove(folders[1]))
        self.assertTrue(second.is_dir())


class VolumeAfterContainers(Base):
    """Rule M4.2 (M4/U-2): a run's volume holds its data, so it goes only after the exact-name reads prove every container of the run absent. A read that
    fails or is cut keeps it, and the cleanup is then inconclusive."""

    def run_data(self) -> tuple[run_registry.Entry, run_registry.Entry]:
        """A launched container of the run and a volume of its data."""
        made = []
        for kind, stem in (("container", "synthetic-writer"), ("volume", "synthetic-data")):
            entry = self.registry.add(kind, run_registry.launch_name(self.registry, stem))
            admitted_launch.launch(self.registry, self.read, [entry], partial(self.engine.add, kind, entry.name, entry.label))
            made.append(entry)
        return made[0], made[1]

    def held(self, entry: run_registry.Entry) -> bool:
        return (entry.kind, entry.name) in self.engine.held

    def cleaner(self, reply: Any = None) -> run_registry.Cleaner:
        """The shared cleaner on the engine; ``reply`` answers the listing of containers in the engine's place."""

        def apart(words: list[str], *_: float) -> tuple[int, str, str]:
            if reply is not None and words[0] == "ps":
                return cast(tuple[int, str, str], reply())
            return self.engine.apart(words)

        return run_registry.Cleaner(self.registry, run_registry.TwoStreams(apart))

    def test_the_volume_stays_while_a_container_of_the_run_is_there_and_goes_once_it_reads_absent(self) -> None:
        container, volume = self.run_data()
        cleaner = self.cleaner()
        self.engine.removal_code = 1
        self.assertFalse(cleaner.remove(container))
        self.engine.removal_code = 0
        self.assertFalse(cleaner.remove(volume))
        self.assertTrue(self.held(volume))
        self.assertIn(volume, cleaner.left)
        self.assertEqual([], [words for words in self.engine.commands if words[:2] == ["volume", "rm"]], "no removal of the volume is sent")
        self.assertTrue(cleaner.remove(container))
        self.assertTrue(cleaner.remove(volume))
        self.assertFalse(self.held(volume))
        self.assertNotIn(volume, cleaner.left)

    def test_a_volume_stays_before_its_containers_removal_was_asked_for_at_all(self) -> None:
        _, volume = self.run_data()
        self.assertFalse(self.cleaner().remove(volume))
        self.assertTrue(self.held(volume))

    def test_a_failed_or_cut_read_of_a_container_keeps_the_volume(self) -> None:
        def raised() -> Any:
            raise TimeoutExpired(["docker", "ps"], 5)

        replies = {
            "a listing that fails": lambda: (1, "", ""),
            "a listing that ends late": raised,
            "a listing cut inside a name": lambda: (0, "synthetic-wri", ""),
            "an empty listing with a diagnostic": lambda: (0, "", WARNING),
            "a listing of a line break alone": lambda: (0, "\n", ""),
        }
        container, volume = self.run_data()
        self.engine.held.pop(("container", container.name))
        for case, reply in replies.items():
            with self.subTest(case=case):
                cleaner = self.cleaner(reply)
                self.assertFalse(cleaner.remove(volume))
                self.assertTrue(self.held(volume))
                self.assertIn(volume, cleaner.left)
                self.assertFalse(cleaner.read_back())

    def test_a_container_with_an_open_launch_keeps_the_volume(self) -> None:
        container, volume = self.run_data()
        cleaner = self.cleaner()
        self.assertTrue(cleaner.remove(container))
        later = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-later"))
        with self.registry.launching([later]):
            self.assertFalse(cleaner.remove(volume))
        self.assertTrue(self.held(volume))

    def test_a_volume_of_an_entry_that_the_labels_proved_stays_while_a_container_is_there(self) -> None:
        container, _ = self.run_data()
        proved = self.registry.add("volume", f"synthetic-unmigrated-{RUN}")
        self.registry.created(proved)
        self.engine.add("volume", proved.name, proved.label)
        self.assertFalse(self.cleaner().remove(proved))
        self.assertTrue(self.held(proved))

    def test_a_volume_that_the_run_did_not_make_is_never_asked_for(self) -> None:
        pending = self.registry.add("volume", f"synthetic-pending-{RUN}")
        self.engine.add("volume", pending.name, pending.label)
        cleaner = self.cleaner()
        self.assertFalse(cleaner.remove(pending))
        self.assertEqual([], self.engine.commands)

    def test_the_teardown_of_a_run_whose_container_stays_keeps_its_volume_and_saves_the_cleanup_as_inconclusive(self) -> None:
        record = run_minimal.MinimalRecord(feature="synthetic", slug="synthetic", rerun="none", sources=())
        state = run_minimal.MinimalRun(record, self.root / "runs", token=RUN)
        state.start()
        self.registry = state.registry
        container, volume = self.run_data()
        engine = self.engine

        def apart(words: list[str], *_: float) -> tuple[int, str, str]:
            if words[0] == "rm":
                return 1, "", "synthetic refusal\n"
            return engine.apart(words)

        def cleaner() -> run_registry.Cleaner:
            return run_registry.Cleaner(state.registry, run_registry.TwoStreams(apart))

        with run_save.stop_rule() as controller, mock.patch.object(run_minimal, "save", return_value=1):
            run_minimal.finalize(
                controller,
                state,
                lambda steps: run_minimal.remove_registered(steps, cleaner(), ("container", "volume")),
                lambda: cleaner().read_back(),
                lambda: False,
            )
        self.assertTrue(self.held(container))
        self.assertTrue(self.held(volume))
        self.assertEqual(run_minimal.LEFT, record.cleanup)
        self.assertEqual([], [words for words in engine.commands if words[:2] == ["volume", "rm"]])


class DecidingReads(Base):
    """The reads that decide: a stop of the deployed broker needs a whole, clean listing and inspect naming the confirmed ID; a kept name is there only by
    a whole, clean exact-name read naming exactly it; a refused target ends the capacity case before the sampler."""

    def test_a_diagnostic_beside_the_broker_s_listing_or_inspect_refuses_the_stop(self) -> None:
        faults = import_runner("deployed_faults")
        found = inspection("kafka")
        for warned in ("ps", "inspect"):
            kafka = faults.KafkaFaultStack.__new__(faults.KafkaFaultStack)
            kafka.confirmed = identity_of("kafka")
            target = kafka.confirmed["id"]
            sent: list[list[str]] = []

            def docker(*words: str, warned: str = warned, sent: list[list[str]] = sent, target: str = target, **_: Any) -> CompletedProcess[str]:
                sent.append(list(words))
                if words[0] == "stop":
                    return CompletedProcess(words, 0, "", "")
                if words[0] == "ps":
                    return CompletedProcess(words, 0, target + "\n", WARNING if warned == "ps" else "")
                if words[2] == faults.stream_features.BROKER_STATE_FORMAT:
                    return CompletedProcess(words, 0, f"{target} false\n", "")
                return CompletedProcess(words, 0, json.dumps(found) + "\n", WARNING if warned == "inspect" else "")

            with self.subTest(warned=warned), run_save.stop_rule(), mock.patch.object(kafka, "docker", docker):
                with self.assertRaises(faults.Blocked):
                    kafka.stop_broker(1)
                self.assertEqual([], [words for words in sent if words[0] == "stop"])

    def test_the_trino_preview_reads_no_identity_beside_a_diagnostic(self) -> None:
        faults = import_runner("deployed_faults")
        found = inspection("trino")

        class Remote:
            def run(self, words: list[str], **_: Any) -> tuple[int, str, str]:
                if words[1] == "ps":
                    return 0, f"{found['id']}\n", WARNING
                return 0, json.dumps(found) + "\n", WARNING

        with mock.patch.object(faults.catalog_proof, "Remote", Remote):
            self.assertIsNone(faults.deployed_identity(faults.connect(faults.TRINO, self.root), "trino"))

    def test_a_kept_name_is_there_only_when_the_exact_name_read_names_exactly_it(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-kept"))
        admitted_launch.launch(self.registry, self.read, [entry], lambda: None)

        def reader(words: list[str]) -> tuple[int, str, str]:
            return (0, "synthetic-different-name\n", "") if words[1:2] == ["inspect"] or words[:1] == ["ps"] and "status=running" not in words else (0, "", "")

        self.assertFalse(run_registry.Cleaner(self.registry, run_registry.TwoStreams(reader)).read_back(keep=[entry]))

    def test_a_refused_target_ends_the_capacity_case_before_the_sampler(self) -> None:
        capacity = import_runner("capacity_probe")
        record = run_minimal.MinimalRecord(feature="synthetic", slug="capacity_sampler", rerun="none", sources=())
        run = SimpleNamespace(token=RUN, registry=self.registry, record=record)
        called: list[str] = []

        def command(program: str, words: list[str], **_: Any) -> CompletedProcess[str]:
            if program == "docker" and words[1:2] == ["inspect"]:
                return CompletedProcess(words, 0, "{}\n", "")
            called.append(program)
            raise TimeoutExpired("synthetic sampler", 1)

        with mock.patch.object(capacity, "run_command", bare(command)):
            capacity.run_cases(run, self.root)
        self.assertEqual([], called)
        self.assertEqual([False], [observation.passed for observation in record.observations])


class SameNameAgain(Base):
    """Lead answer Q4 a (Dec 5 2026): where the code under test names a container (the deploy role of PostgreSQL), a re-creation after the run's own
    removal keeps that name, and each one reads it free again by a fresh whole, clean read, never an earlier one. A name that is not free launches nothing."""

    def launched(self) -> tuple[run_registry.Entry, list[str], list[list[str]]]:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
        reads: list[list[str]] = []
        answer = self.read

        def read(words: list[str]) -> tuple[int, str, str]:
            reads.append(words)
            return answer(words)

        self.read = read  # type: ignore[method-assign]
        sent: list[str] = []
        admitted_launch.launch(self.registry, self.read, [entry], lambda: sent.append("first"))
        return entry, sent, reads

    def test_each_launch_again_reads_the_name_free_anew(self) -> None:
        entry, sent, reads = self.launched()
        for again in ("second", "third"):
            before = len(reads)
            admitted_launch.launch_again(self.registry, self.read, [entry], partial(sent.append, again))
            self.assertTrue(any(entry.name in words for words in reads[before:]))
        self.assertEqual(["first", "second", "third"], sent)

    def test_a_name_that_is_not_free_again_launches_nothing_and_stays_the_run_s(self) -> None:
        entry, sent, _ = self.launched()
        self.engine.add("container", entry.name, entry.label)
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch_again(self.registry, self.read, [entry], lambda: sent.append("again"))
        self.assertEqual(["first"], sent)
        self.assertFalse(self.registry.refused(entry))
        self.assertTrue(self.registry.cleared(entry))

    def test_a_read_that_gives_no_answer_launches_nothing_again(self) -> None:
        entry, sent, _ = self.launched()

        def silent(words: list[str]) -> tuple[int, str, str]:
            raise TimeoutError("synthetic read without an answer")

        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch_again(self.registry, silent, [entry], lambda: sent.append("again"))
        self.assertEqual(["first"], sent)
        self.assertFalse(self.registry.refused(entry))

    def test_a_name_that_the_cleanup_removed_is_never_launched_again(self) -> None:
        entry, sent, _ = self.launched()
        self.assertTrue(run_registry.Cleaner(self.registry, self.engine).remove(entry))
        with self.assertRaises(admitted_launch.NameSpent):
            admitted_launch.launch_again(self.registry, self.read, [entry], lambda: sent.append("again"))
        self.assertEqual(["first"], sent)

    def test_a_name_never_launched_is_no_launch_again(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic"))
        with self.assertRaises(ValueError):
            admitted_launch.launch_again(self.registry, self.read, [entry], lambda: None)


# Kubernetes' exact reply to a get of a pod that is not there, on standard error.
POD_ABSENT = 'Error from server (NotFound): pods "{name}" not found\n'


def pod_list(*names: str) -> str:
    """A whole list of pods of the namespace ``airbyte`` as the API writes it, with a row for each of ``names``."""
    rows = [{"metadata": {"name": name, "namespace": "airbyte", "uid": f"uid-{name}"}} for name in names]
    return json.dumps({"kind": "PodList", "apiVersion": "v1", "metadata": {"resourceVersion": "7"}, "items": rows}) + "\n"


class PodNames(Base):
    """Lead answer Q3 c (Dec 5 2026): a probe pod launches through the one launch path. Its name is free only when the get of that exact name and namespace
    exits 1 with nothing on standard output and Kubernetes' exact NotFound form, and the exact-name listing is one whole, clean, empty list; anything else
    is unclear and launches nothing."""

    NAME = f"probe-{RUN}-0a1b2c3d"

    def reader(self, get: tuple[int, str, str], listing: tuple[int, str, str]) -> Any:
        asked: list[list[str]] = []

        def read(words: list[str]) -> tuple[int, str, str]:
            asked.append(words)
            return get if words[:2] == ["get", "pod"] else listing

        read.asked = asked  # type: ignore[attr-defined]
        return read

    def test_only_the_exact_not_found_and_a_whole_clean_empty_listing_read_free(self) -> None:
        absent = (1, "", POD_ABSENT.format(name=self.NAME))
        cases: tuple[tuple[str, tuple[int, str, str], tuple[int, str, str], bool | None], ...] = (
            ("free", absent, (0, pod_list(), ""), True),
            ("the get shows the pod", (0, "{}", ""), (0, pod_list(), ""), False),
            ("the listing shows the pod", absent, (0, pod_list(self.NAME), ""), False),
            ("another error of the get", (1, "", "Unable to connect to the server\n"), (0, pod_list(), ""), None),
            ("the not-found form of another name", (1, "", POD_ABSENT.format(name="probe-other")), (0, pod_list(), ""), None),
            ("another exit of the get", (2, "", POD_ABSENT.format(name=self.NAME)), (0, pod_list(), ""), None),
            ("a listing that fails", absent, (1, "", ""), None),
            ("a listing with an error text", absent, (0, pod_list(), "warning\n"), None),
            ("a listing that is cut", absent, (0, pod_list()[:-20], ""), None),
            ("a listing of another kind", absent, (0, pod_list().replace("PodList", "List"), ""), None),
        )
        for label, get, listing, expected in cases:
            with self.subTest(label):
                read = self.reader(get, listing)
                self.assertIs(expected, run_registry.name_free(read, "pod", f"airbyte/{self.NAME}"))
                self.assertEqual(["get", "pod", self.NAME, "--namespace", "airbyte"], read.asked[0][:5])

    def test_a_pod_launches_only_under_a_name_read_free_and_a_taken_one_sends_nothing(self) -> None:
        for taken in (False, True):
            with self.subTest(taken=taken):
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="pod_launch_"))), RUN)
                entry = registry.add("pod", f"airbyte/{self.NAME}")
                listing = (0, pod_list(self.NAME) if taken else pod_list(), "")
                read = self.reader((0, "{}", "") if taken else (1, "", POD_ABSENT.format(name=self.NAME)), listing)
                sent: list[str] = []
                if taken:
                    with self.assertRaises(admitted_launch.NameTaken):
                        admitted_launch.launch(registry, read, [entry], partial(sent.append, "run"))
                else:
                    admitted_launch.launch(registry, read, [entry], partial(sent.append, "run"))
                self.assertEqual(([] if taken else ["run"], not taken, taken), (sent, registry.cleared(entry), registry.refused(entry)))

    def test_a_refused_pod_name_that_something_else_holds_is_neither_deleted_nor_counted_by_the_read_back(self) -> None:
        entry = self.registry.add("pod", f"airbyte/{self.NAME}")
        read = self.reader((0, "{}", ""), (0, pod_list(self.NAME), ""))
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, read, [entry], lambda: None)
        kube = Kube()
        kube.add("pod", self.NAME, "uid-of-another", {})
        cleaner = run_registry.Cleaner(self.registry, self.engine, cluster=kube)
        self.assertFalse(cleaner.remove(entry), "a refused name is never the run's to remove")
        self.assertTrue(cleaner.cluster_clear([]))
        self.assertEqual([], kube.deletions())


def in_recreate_send(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> bool:
    """Whether ``node`` stands in a lambda that is the ``send`` of an ``admitted_launch.launch_recreate`` call, so it runs only once the call sends it."""
    path = [node]
    child, parent = node, parents.get(node)
    while parent is not None:
        sent = child.value if isinstance(child, ast.keyword) else child
        if isinstance(parent, ast.Call) and launch_scan.is_launch_call(parent) and launch_scan.send_of(parent) is sent:
            function = parent.func
            name = function.id if isinstance(function, ast.Name) else function.attr if isinstance(function, ast.Attribute) else ""
            return name == "launch_recreate" and any(isinstance(step, ast.Lambda) for step in path)
        child, parent = parent, parents.get(parent)
        path.append(child)
    return False


class FreshRecreate(Base):
    """Rule M4.1(c) for a Compose recreate (``up --force-recreate``): the new container of the service gets a fresh launch-unique name, registered and read
    free before the recreate, and the override that names it is written only once the name read free. A taken name recreates nothing."""

    PROJECT = f"synthetic_project-{RUN}-0a1b2c3d"
    STEM = re.compile(rf"synthetic-{RUN}-[0-9a-f]{{8}}")

    def recreate(self, override: Path, sends: list[tuple[str, str]]) -> str:
        def send() -> str:
            text = override.read_text()
            named = str(yaml.safe_load(text)["services"]["synthetic"]["container_name"])
            sends.append((named, text))
            self.engine.add("container", named, f"{run_registry.COMPOSE_LABEL}={self.PROJECT}")
            return named

        return admitted_launch.launch_recreate(self.registry, self.read, override, self.PROJECT, "synthetic", send)

    def test_each_recreate_launches_under_a_fresh_name_read_free_and_never_an_earlier_one(self) -> None:
        override = self.root / "recreate.yml"
        earlier = self.registry.add("container", f"{self.PROJECT}-synthetic-1", f"{run_registry.COMPOSE_LABEL}={self.PROJECT}")
        reads: list[list[str]] = []
        answer = self.read

        def read(words: list[str]) -> tuple[int, str, str]:
            reads.append(words)
            return answer(words)

        self.read = read  # type: ignore[method-assign]
        sends: list[tuple[str, str]] = []
        first, second = self.recreate(override, sends), self.recreate(override, sends)
        self.assertEqual([first, second], [named for named, _ in sends])
        self.assertEqual(3, len({earlier.name, first, second}))
        for name in (first, second):
            with self.subTest(name=name):
                self.assertIsNotNone(self.STEM.fullmatch(name))
                (entry,) = [entry for entry in self.registry.entries("container") if entry.name == name]
                self.assertEqual(f"{run_registry.COMPOSE_LABEL}={self.PROJECT}", entry.label)
                self.assertTrue(self.registry.cleared(entry))
                self.assertTrue(any(name in words for words in reads))

    def test_a_recreate_whose_fresh_name_is_taken_sends_nothing_and_leaves_the_override(self) -> None:
        override = self.root / "recreate.yml"
        override.write_text("services: {}\n")
        taken = f"synthetic-{RUN}-89abcdef"
        self.engine.add("container", taken, "owner=someone-else")
        sends: list[tuple[str, str]] = []
        with (
            mock.patch.object(run_registry, "launch_name", lambda registry, stem: f"{stem}-{registry.run}-89abcdef"),
            self.assertRaises(admitted_launch.NameTaken),
        ):
            self.recreate(override, sends)
        self.assertEqual(([], "services: {}\n"), (sends, override.read_text()))
        (entry,) = self.registry.entries("container")
        self.assertTrue(self.registry.refused(entry))
        self.assertIn(("container", taken), self.engine.held)

    def test_caddy_s_container_after_a_recreate_is_the_new_one_and_a_fresh_project_takes_its_own_name(self) -> None:
        caddy = import_runner("stack_caddy")
        local = caddy.LocalRun(SimpleNamespace(token=RUN, registry=self.registry))
        local.register_project()
        local.recreate_file = self.root / "recreate.yml"
        data_cache.write_text(local.recreate_file, admitted_launch.EMPTY_OVERRIDE)
        local.reader = lambda: self.read
        first = cast(run_registry.Entry, local.caddy)
        stack = SimpleNamespace(compose_run=lambda *_, **__: (0, ""), record=SimpleNamespace(check=lambda *_, **__: False))
        self.assertEqual((0, ""), caddy.recreate(stack, local, "--wait"))
        after = cast(run_registry.Entry, local.caddy)
        self.assertNotEqual(first.name, after.name)
        self.assertEqual(after, admitted_launch.recreated(self.registry, local.recreate_file, "caddy"))
        local.renew()
        self.assertIsNone(admitted_launch.recreated(self.registry, local.recreate_file, "caddy"))
        self.assertEqual(f"{local.project}-caddy-1", cast(run_registry.Entry, local.caddy).name)

    def test_a_force_recreate_of_a_runner_stands_only_in_the_send_of_a_recreate_launch(self) -> None:
        # Only a listed line is exempt (NOT_A_RUN_LAUNCH), never the rest of its runner.
        outside: dict[str, list[int]] = {}
        for path in sorted(test_launch_names.E2E.glob("*.py")):
            if path.stem in test_launch_names.NOT_MIGRATED:
                continue
            text = path.read_text()
            tree = ast.parse(text)
            parents = launch_scan.parents_of(tree)
            lines = [
                node.lineno
                for node in ast.walk(tree)
                if isinstance(node, ast.Constant)
                and node.value == "--force-recreate"
                and not in_recreate_send(node, parents)
                and (path.stem, test_launch_names.flagged_text(text.splitlines(), node.lineno)) not in test_launch_names.NOT_A_RUN_LAUNCH
            ]
            if lines:
                outside[path.stem] = lines
        self.assertEqual({}, outside, "a recreate outside admitted_launch.launch_recreate")


class RecreateAfterAbsence(Base):
    """Rule M4.2: a recreate is sent only after a whole, clean read of the exact name proved each earlier container of the service absent. The run's own
    container is stopped and removed first; one that is not proved gone, or is not the run's, recreates nothing."""

    PROJECT = f"synthetic_project-{RUN}-0a1b2c3d"
    LABEL = f"{run_registry.COMPOSE_LABEL}={PROJECT}"

    def setUp(self) -> None:
        super().setUp()
        self.override = self.root / "recreate.yml"
        data_cache.write_text(self.override, admitted_launch.EMPTY_OVERRIDE)
        self.sends: list[tuple[str, list[str]]] = []
        self.earlier = self.registry.add("container", f"{self.PROJECT}-synthetic-1", self.LABEL)
        admitted_launch.launch(self.registry, self.read, [self.earlier], lambda: self.engine.add("container", self.earlier.name, self.LABEL, running=True))

    def present(self) -> list[str]:
        return sorted(name for kind, name in self.engine.held if kind == "container")

    def recreate(self, read: Any = None) -> str:
        def send() -> str:
            named = str(yaml.safe_load(self.override.read_text())["services"]["synthetic"]["container_name"])
            self.sends.append((named, self.present()))
            self.engine.add("container", named, self.LABEL, running=True)
            return named

        return admitted_launch.launch_recreate(self.registry, read or self.read, self.override, self.PROJECT, "synthetic", send)

    def refused(self, read: Any = None, *, registered: bool = True) -> None:
        """Nothing is sent. By rule G2 the replacement's name is registered and its override line written and read back before the earlier container is
        asked anything, so a refused recreate leaves that name registered and named by the override, never launched (moved from "nothing is registered and
        the override names nothing", the order before the Docker step gate). A recreate that the record refuses before any step (``registered`` false: a
        launch of the run is not settled) registers nothing."""
        entries = self.registry.entries("container")
        with self.assertRaises(admitted_launch.NameTaken):
            self.recreate(read)
        self.assertEqual([], self.sends, "nothing is sent")
        added = [entry for entry in self.registry.entries("container") if entry not in entries]
        if not registered:
            self.assertEqual([], added, "nothing is registered")
            return
        self.assertEqual(1, len(added), "the replacement alone is registered")
        named = yaml.safe_load(self.override.read_text())["services"]["synthetic"]["container_name"]
        self.assertEqual(added[0].name, named, "the override names the replacement")
        self.assertNotIn(added[0].name, self.present(), "the replacement is never launched")

    def test_the_container_that_the_service_has_is_stopped_removed_and_read_absent_before_the_recreate_is_sent(self) -> None:
        named = self.recreate()
        self.assertEqual([(named, [])], self.sends)
        words = [command for command in self.engine.commands if command[0] in ("stop", "rm")]
        self.assertEqual(["stop", "rm"], [command[0] for command in words])
        self.assertEqual([self.earlier.name] * 2, [command[-1] for command in words])

    def test_the_container_of_an_earlier_recreate_is_proved_absent_before_the_next(self) -> None:
        first = self.recreate()
        second = self.recreate()
        self.assertNotEqual(first, second)
        self.assertEqual([(first, []), (second, [])], self.sends)
        self.assertEqual([second], self.present())

    def test_a_container_that_reads_absent_already_is_asked_nothing(self) -> None:
        self.engine.held.clear()
        named = self.recreate()
        self.assertEqual([(named, [])], self.sends)
        self.assertEqual([], [command for command in self.engine.commands if command[0] in ("stop", "rm")])

    def test_a_removal_that_leaves_the_container_recreates_nothing(self) -> None:
        self.engine.removal_code = 1
        self.refused()
        self.assertEqual([self.earlier.name], self.present())

    def test_a_failed_or_cut_read_of_the_earlier_container_recreates_nothing(self) -> None:
        def raised() -> Any:
            raise TimeoutExpired(["docker", "ps"], 5)

        replies = {
            "a listing that fails": lambda: (1, "", ""),
            "a listing that ends late": raised,
            "a listing cut inside a name": lambda: (0, "synthetic_proj", ""),
            "an empty listing with a diagnostic": lambda: (0, "", WARNING),
        }
        self.engine.held.clear()
        for case, reply in replies.items():

            def read(words: list[str], reply: Any = reply) -> tuple[int, str, str]:
                if words[0] == "ps" and f"name=^/{self.earlier.name}$" in words:
                    return cast(tuple[int, str, str], reply())
                return self.engine.apart(words)

            with self.subTest(case=case):
                self.refused(read)

    def test_a_name_that_the_run_never_read_free_is_not_removed_and_recreates_nothing(self) -> None:
        self.engine.held.clear()
        other = self.registry.add("container", f"synthetic-{RUN}-89abcdef", self.LABEL)
        self.engine.add("container", other.name, "owner=someone-else")
        self.refused()
        self.assertEqual([other.name], self.present())
        self.assertEqual([], [command for command in self.engine.commands if command[0] in ("stop", "rm")])

    def test_a_launch_that_is_not_settled_recreates_nothing(self) -> None:
        later = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-other"))
        with self.assertRaises(TimeoutExpired):
            admitted_launch.launch(self.registry, self.read, [later], cut_after_start)
        self.refused(registered=False)
        self.assertEqual([self.earlier.name], self.present())
        self.assertEqual([], [command for command in self.engine.commands if command[0] in ("stop", "rm")])

    def test_the_container_of_another_service_and_of_another_project_is_left_alone(self) -> None:
        other = self.registry.add("container", f"{self.PROJECT}-synthetic-other-1", self.LABEL)
        admitted_launch.launch(self.registry, self.read, [other], lambda: self.engine.add("container", other.name, self.LABEL, running=True))
        elsewhere = self.registry.add("container", f"synthetic-{RUN}-01234567", f"{run_registry.COMPOSE_LABEL}=synthetic_other-{RUN}-0a1b2c3d")
        admitted_launch.launch(self.registry, self.read, [elsewhere], lambda: self.engine.add("container", elsewhere.name, elsewhere.label, running=True))
        named = self.recreate()
        self.assertEqual([(named, sorted([other.name, elsewhere.name]))], self.sends)


class RetiredNames(Base):
    """Review of round 4, Medium 3: a recreate checks the seal and writes the replaced name as retired before its first Docker command, and no later launch
    takes a retired name."""

    PROJECT = f"synthetic_project-{RUN}-0a1b2c3d"
    LABEL = f"{run_registry.COMPOSE_LABEL}={PROJECT}"

    def setUp(self) -> None:
        super().setUp()
        self.override = self.root / "recreate.yml"
        data_cache.write_text(self.override, admitted_launch.EMPTY_OVERRIDE)
        self.sends: list[str] = []
        self.earlier = self.registry.add("container", f"{self.PROJECT}-synthetic-1", self.LABEL)
        admitted_launch.launch(self.registry, self.read, [self.earlier], lambda: self.engine.add("container", self.earlier.name, self.LABEL, running=True))
        self.engine.commands.clear()

    def recreate(self, read: Any = None) -> str:
        def send() -> str:
            named = str(yaml.safe_load(self.override.read_text())["services"]["synthetic"]["container_name"])
            self.sends.append(named)
            self.engine.add("container", named, self.LABEL, running=True)
            return named

        return admitted_launch.launch_recreate(self.registry, read or self.read, self.override, self.PROJECT, "synthetic", send)

    def ordinary(self) -> None:
        def send() -> None:
            self.sends.append(self.earlier.name)
            self.engine.add("container", self.earlier.name, self.LABEL, running=True)

        admitted_launch.launch(self.registry, self.read, [self.earlier], send)

    def test_a_recreate_after_the_seal_sends_no_docker_command(self) -> None:
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            self.recreate()
        self.assertEqual([], self.engine.commands)
        self.assertIn(("container", self.earlier.name), self.engine.held)
        self.assertIn(self.earlier.name, self.engine.running)
        self.assertEqual([], self.sends)

    def test_a_recreate_after_the_seal_reads_nothing_also_when_the_container_is_gone(self) -> None:
        self.engine.held.clear()
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            self.recreate()
        self.assertEqual([], self.engine.commands)

    def test_the_replaced_name_is_retired_on_disk_before_the_first_docker_command(self) -> None:
        seen: list[tuple[str, bool]] = []

        def read(words: list[str]) -> tuple[int, str, str]:
            loaded = run_registry.Registry.load(self.registry.path)
            seen.append((words[0], loaded.retired(loaded.entries("container")[0])))
            return self.engine.apart(words)

        self.recreate(read)
        self.assertEqual(("container", True), seen[0])
        self.assertIn(("stop", True), seen)
        self.assertIn(("rm", True), seen)

    def test_a_retirement_that_cannot_be_written_sends_no_docker_command(self) -> None:
        real = run_registry.append_line

        def refuse(path: Path, document: dict[str, object]) -> None:
            if document.get("event") == "retired":
                raise OSError("synthetic full disk")
            real(path, document)

        with mock.patch.object(run_registry, "append_line", refuse), self.assertRaises(run_registry.RegistryWriteError):
            self.recreate()
        self.assertEqual([], self.engine.commands)
        self.assertIn(self.earlier.name, self.engine.running)

    def test_an_ordinary_launch_under_the_replaced_name_is_refused(self) -> None:
        named = self.recreate()
        with self.assertRaises(admitted_launch.NameSpent):
            self.ordinary()
        self.assertEqual([named], self.sends)
        self.assertNotIn(("container", self.earlier.name), self.engine.held)

    def test_the_name_of_a_predecessor_that_read_absent_already_is_retired_too(self) -> None:
        self.engine.held.clear()
        named = self.recreate()
        with self.assertRaises(admitted_launch.NameSpent):
            self.ordinary()
        self.assertEqual([named], self.sends)

    def test_the_name_stays_retired_when_its_removal_was_asked_and_failed(self) -> None:
        self.engine.removal_code = 1
        with self.assertRaises(admitted_launch.RecreateUnproved):
            self.recreate()
        with self.assertRaises(admitted_launch.NameSpent):
            self.ordinary()
        self.assertEqual([], self.sends)

    def test_the_name_of_an_earlier_recreate_is_retired_by_the_next(self) -> None:
        first = self.recreate()
        second = self.recreate()
        entry = next(entry for entry in self.registry.entries("container") if entry.name == first)
        with self.assertRaises(admitted_launch.NameSpent):
            admitted_launch.launch(self.registry, self.read, [entry], lambda: self.sends.append("again"))
        self.assertEqual([first, second], self.sends)

    def test_a_registry_that_is_loaded_again_holds_the_retired_name(self) -> None:
        self.recreate()
        loaded = run_registry.Registry.load(self.registry.path)
        replaced, fresh = loaded.entries("container")
        self.assertTrue(loaded.retired(replaced))
        self.assertFalse(loaded.retired(fresh))
        self.assertTrue(self.registry.whole())

    def test_the_name_that_the_cleanup_asked_to_remove_is_retired_on_disk(self) -> None:
        self.assertTrue(run_registry.Cleaner(self.registry, self.engine).remove(self.earlier))
        loaded = run_registry.Registry.load(self.registry.path)
        self.assertTrue(loaded.retired(loaded.entries("container")[0]))

    def test_the_cleanup_removes_nothing_when_the_retirement_cannot_be_written(self) -> None:
        cleaner = run_registry.Cleaner(self.registry, self.engine)
        with mock.patch.object(run_registry, "append_line", side_effect=OSError("synthetic full disk")):
            self.assertFalse(cleaner.remove(self.earlier))
        self.assertEqual([], self.engine.commands)
        self.assertIn(("container", self.earlier.name), self.engine.held)
        self.assertIn(self.earlier, cleaner.left)
        self.assertFalse(self.registry.whole())
        self.assertTrue(self.registry.retired(self.earlier))
        with self.assertRaises(run_registry.RegistryWriteError):
            self.ordinary()
        self.assertEqual(([], []), (self.engine.commands, self.sends))

    def test_a_retirement_line_that_names_no_launched_entry_refuses_the_file(self) -> None:
        self.registry.add("folder", f"/synthetic/scratch_{RUN}")
        for number in (2, 9, "1"):
            with self.subTest(number=number):
                path = self.root / f"planted-{number}.jsonl"
                path.write_text(self.registry.path.read_text() + json.dumps({"event": "retired", "number": number}) + "\n")
                with self.assertRaisesRegex(ValueError, "names no entry|only a name of the one launch path"):
                    run_registry.Registry.load(path)

    def test_a_launch_again_after_the_seal_reads_nothing(self) -> None:
        self.engine.held.clear()
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            admitted_launch.launch_again(self.registry, self.read, [self.earlier], lambda: self.sends.append("again"))
        self.assertEqual(([], []), (self.engine.commands, self.sends))

    def test_a_launch_again_under_a_replaced_name_reads_nothing(self) -> None:
        self.recreate()
        self.engine.commands.clear()
        with self.assertRaises(admitted_launch.NameSpent):
            admitted_launch.launch_again(self.registry, self.read, [self.earlier], lambda: self.sends.append("again"))
        self.assertEqual([], self.engine.commands)

    def test_a_one_off_after_the_seal_reads_nothing(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-one-off"))
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            admitted_launch.launched_one_off(self.registry, entry, self.read, lambda: self.sends.append("one-off"))
        self.assertEqual(([], []), (self.engine.commands, self.sends))

    def test_a_one_off_under_a_retired_name_reads_and_sends_nothing(self) -> None:
        self.recreate()
        self.engine.commands.clear()
        sent = list(self.sends)
        with self.assertRaises(admitted_launch.NameSpent):
            admitted_launch.launched_one_off(self.registry, self.earlier, self.read, lambda: self.sends.append("one-off"))
        self.assertEqual(([], sent), (self.engine.commands, self.sends))


class ProjectDeclarations(Base):
    """Rule M4.2: what a Compose project of the run can make is registered from what its own Compose files declare, not from a list that a runner keeps, so
    ``launch_up`` and ``launch_one_off`` read free and clean every volume and network that the project's commands create."""

    PROJECT = f"synthetic-project-{RUN}-0a1b2c3d"
    LABEL = f"{run_registry.COMPOSE_LABEL}={PROJECT}"

    def setUp(self) -> None:
        super().setUp()
        self.compose = self.root / "compose"
        (self.compose / "services").mkdir(parents=True)
        self.write("compose.yml", "include:\n  - services/web.yml\n  - path: services/store.yml\n  - services/job.yml\n")
        self.write(
            "services/web.yml",
            """services:
  web:
    image: synthetic
    depends_on:
      store:
        condition: service_healthy
    networks: [default, front]
    volumes:
      - web_data:/data
      - web_scratch:/scratch
      - ./conf:/conf:ro
      - /var/run/synthetic.sock:/var/run/synthetic.sock
      - ${SYNTHETIC_DIR}:/in
      - type: tmpfs
        target: /tmp
      - /anonymous
volumes:
  web_data:
  web_scratch:
    driver: local
  declared_and_unmounted:
networks:
  front: {}
""",
        )
        self.write(
            "services/store.yml",
            """services:
  store:
    image: synthetic
    volumes:
      - type: volume
        source: store_data
        target: /store
      - shared_elsewhere:/shared
volumes:
  store_data:
  shared_elsewhere:
    external: true
""",
        )
        self.write(
            "services/job.yml",
            """services:
  job:
    image: synthetic
    profiles: [job]
    networks:
      back: {}
      platform: {}
    volumes:
      - job_scratch:/scratch
volumes:
  job_scratch:
networks:
  back:
  platform:
    external: true
    name: ${PLATFORM_NETWORK}
""",
        )

    def write(self, name: str, text: str) -> None:
        (self.compose / name).write_text(text)

    def register(self, services: tuple[str, ...], **options: Any) -> set[tuple[str, str]]:
        entries = run_registry.register_project(self.registry, self.compose, self.PROJECT, services, **options)
        self.assertEqual(entries, self.registry.entries())
        self.assertEqual({self.LABEL}, {entry.label for entry in entries})
        return {(entry.kind, entry.name.removeprefix(self.PROJECT)) for entry in entries}

    def test_an_up_registers_its_containers_and_every_volume_and_network_that_they_and_what_they_wait_for_declare(self) -> None:
        expected = {
            ("container", "-web-1"),
            ("container", "-store-1"),
            ("volume", "_web_data"),
            ("volume", "_web_scratch"),
            ("volume", "_store_data"),
            ("network", "_default"),
            ("network", "_front"),
        }
        self.assertEqual(expected, self.register(("web",)))

    def test_a_one_off_registers_the_volumes_and_networks_of_its_service_and_no_container(self) -> None:
        self.assertEqual({("volume", "_job_scratch"), ("network", "_back")}, self.register((), one_offs=("job",)))

    def test_a_file_that_is_named_is_the_project_s_file(self) -> None:
        self.write("overlay.yml", "services:\n  probe:\n    image: synthetic\n    volumes: [probe_scratch:/scratch]\nvolumes:\n  probe_scratch:\n")
        self.assertEqual({("volume", "_probe_scratch"), ("network", "_default")}, self.register((), files=("overlay.yml",), one_offs=("probe",)))

    def test_a_later_file_adds_to_what_an_earlier_one_declares_for_a_service(self) -> None:
        self.write("more.yml", "services:\n  store:\n    volumes: [extra_scratch:/extra]\nvolumes:\n  extra_scratch:\n")
        made = self.register(("store",), files=("compose.yml", "more.yml"))
        self.assertEqual({("container", "-store-1"), ("volume", "_store_data"), ("volume", "_extra_scratch"), ("network", "_default")}, made)

    def test_what_the_files_do_not_decide_is_refused_and_nothing_is_registered(self) -> None:
        refused = {
            "a service that no file declares": ("services:\n  other:\n    image: synthetic\n", ("absent",)),
            "a volume that no file declares": ("services:\n  odd:\n    volumes: [undeclared:/x]\n", ("odd",)),
            "a network that no file declares": ("services:\n  odd:\n    networks: [undeclared]\n", ("odd",)),
            "a volume under a name of its own": ("services:\n  odd:\n    volumes: [fixed:/x]\nvolumes:\n  fixed:\n    name: host-wide\n", ("odd",)),
            "a network under a name of its own": ("services:\n  odd:\n    networks: [fixed]\nnetworks:\n  fixed:\n    name: host-wide\n", ("odd",)),
            "a service that it waits for and no file declares": ("services:\n  odd:\n    depends_on: [absent]\n", ("odd",)),
            "a file that is no Compose document": ("- synthetic\n", ("odd",)),
        }
        for case, (text, services) in refused.items():
            with self.subTest(case=case):
                self.write("refused.yml", text)
                with self.assertRaises(ValueError):
                    run_registry.register_project(self.registry, self.compose, self.PROJECT, services, files=("refused.yml",))
                self.assertEqual([], self.registry.entries())

    def test_an_up_reads_every_declared_scratch_volume_free_before_it_is_sent(self) -> None:
        self.register(("web",))
        self.engine.add("volume", f"{self.PROJECT}_web_scratch", "owner=someone-else")
        sent: list[str] = []
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch_up(self.registry, self.read, self.PROJECT, ["web"], lambda: sent.append("up"))
        self.assertEqual([], sent)

    def test_what_a_guarded_start_leaves_in_the_trial_project_is_removed_and_read_back_clean(self) -> None:
        """The guard's start creates everything in the trial project and removes it; what a removal of its own missed is the cleanup's."""
        for left in ((), ("volume",), ("container", "network", "volume")):
            with self.subTest(left=left), tempfile.TemporaryDirectory() as folder:
                registry, engine = run_registry.Registry(Path(folder), RUN), Engine()
                entries = run_registry.register_project(registry, self.compose, self.PROJECT, ("web",), guarded=True)

                def up(engine: Engine = engine, entries: list[run_registry.Entry] = entries, left: tuple[str, ...] = left) -> None:
                    for entry in entries:
                        if entry.label == self.LABEL or entry.kind in left:
                            engine.add(entry.kind, entry.name, entry.label)

                def read(words: list[str], engine: Engine = engine) -> tuple[int, str, str]:
                    return (*engine(words), "")

                admitted_launch.launch_up(registry, read, self.PROJECT, ["web"], up)
                cleaner = run_registry.Cleaner(registry, engine)
                cleaner.prove_pending()
                for kind in ("container", "network", "volume"):
                    for entry in registry.entries(kind):
                        self.assertTrue(cleaner.remove(entry), entry.name)
                self.assertTrue(cleaner.read_back())
                self.assertEqual({}, engine.held)

    def test_a_name_of_the_trial_project_that_is_taken_launches_nothing(self) -> None:
        run_registry.register_project(self.registry, self.compose, self.PROJECT, ("web",), guarded=True)
        self.engine.add("volume", f"{self.PROJECT}-guardtrial_web_scratch", "owner=someone-else")
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch_up(self.registry, self.read, self.PROJECT, ["web"], lambda: self.fail("sent"))

    def test_what_an_up_made_from_the_declarations_is_removed_and_read_back_clean(self) -> None:
        self.register(("web",))

        def up() -> None:
            for entry in self.registry.entries():
                self.engine.add(entry.kind, entry.name, entry.label)

        admitted_launch.launch_up(self.registry, self.read, self.PROJECT, ["web"], up)
        cleaner = run_registry.Cleaner(self.registry, self.engine)
        cleaner.prove_pending()
        for kind in ("container", "network", "volume"):
            for entry in self.registry.entries(kind):
                self.assertTrue(cleaner.remove(entry))
        self.assertEqual({}, self.engine.held)
        self.assertTrue(cleaner.read_back())

    def test_the_project_s_own_files_give_the_scratch_volumes_of_every_service_that_mounts_one(self) -> None:
        folder = Path(run_registry.__file__).resolve().parents[2] / "compose"
        services = tuple(sorted(run_registry.service_definitions(folder)))
        entries = run_registry.register_project(self.registry, folder, self.PROJECT, (), one_offs=services)
        volumes = {entry.name.removeprefix(f"{self.PROJECT}_") for entry in entries if entry.kind == "volume"}
        mounted = {
            str(mount).split(":")[0]
            for definition in run_registry.service_definitions(folder).values()
            for mount in definition.get("volumes") or []
            if re.fullmatch(r"[a-z][a-z0-9_]*scratch", str(mount).split(":")[0])
        }
        self.assertTrue(mounted)
        self.assertLessEqual(mounted, volumes)

    def test_no_phase_two_runner_on_the_one_launch_path_keeps_its_own_volume_list(self) -> None:
        keeping: list[str] = []
        for name in PROJECT_RUNNERS:
            path = test_launch_names.E2E / f"{name}.py"
            if path.is_file() and re.search(r"register_compose\(|^ *VOLUMES *[:=]|[( ]VOLUMES\b|\.VOLUMES\b", path.read_text(), re.MULTILINE):
                keeping.append(name)
        self.assertEqual([], keeping, "a volume list beside the project's Compose files")


class DependencyContainers(Base):
    """Review of round 4, High 2: an ``up`` of a service starts every service that it waits for, so the container of each is registered, read free and marked
    before the ``up``, and proved absent before any of the run's data goes."""

    PROJECT = f"synthetic-project-{RUN}-0a1b2c3d"
    LABEL = f"{run_registry.COMPOSE_LABEL}={PROJECT}"
    WEB = f"{PROJECT}-web-1"
    STORE = f"{PROJECT}-store-1"

    def setUp(self) -> None:
        super().setUp()
        self.compose = self.root / "compose"
        self.compose.mkdir()
        self.declare("web:\n    image: synthetic\n    depends_on: [store]\n  store:\n    image: synthetic\n")
        self.sent: list[str] = []

    def declare(self, services: str) -> None:
        (self.compose / "compose.yml").write_text(f"services:\n  {services}")

    def register(self, *services: str) -> list[run_registry.Entry]:
        return run_registry.register_project(self.registry, self.compose, self.PROJECT, services)

    def containers(self) -> set[str]:
        return {entry.name.removeprefix(self.PROJECT) for entry in self.registry.entries("container")}

    def up(self, *services: str) -> None:
        def send() -> None:
            self.sent.append("up")
            for name in (self.WEB, self.STORE):
                self.engine.add("container", name, self.LABEL, running=True)

        admitted_launch.launch_up(self.registry, self.read, self.PROJECT, list(services), send)

    def test_every_way_in_which_a_service_brings_another_up_registers_that_container(self) -> None:
        ways = {
            "a list of what it waits for": "depends_on: [store]",
            "a condition on what it waits for": "depends_on:\n      store:\n        condition: service_started",
            "a link": "links: [store]",
            "a link under another name": "links: ['store:database']",
            "a shared volume": "volumes_from: ['store:ro']",
            "a shared network": "network_mode: service:store",
            "a shared IPC namespace": "ipc: service:store",
            "a shared process namespace": "pid: service:store",
        }
        for case, line in ways.items():
            with self.subTest(case=case):
                folder = self.root / case
                folder.mkdir()
                registry = run_registry.Registry(folder, RUN)
                self.declare(f"web:\n    image: synthetic\n    {line}\n  store:\n    image: synthetic\n")
                entries = run_registry.register_project(registry, self.compose, self.PROJECT, ["web"])
                self.assertEqual({self.WEB, self.STORE}, {entry.name for entry in entries if entry.kind == "container"})

    def test_what_a_dependency_waits_for_is_registered_too(self) -> None:
        self.declare("web:\n    depends_on: [store]\n  store:\n    depends_on: [disk]\n  disk:\n    image: synthetic\n  alone:\n    image: synthetic\n")
        self.register("web")
        self.assertEqual({"-web-1", "-store-1", "-disk-1"}, self.containers())

    def test_a_network_or_a_namespace_that_is_no_service_brings_nothing_up(self) -> None:
        for line in ("network_mode: host", "ipc: shareable", "pid: host", "volumes_from: ['container:synthetic-elsewhere']"):
            with self.subTest(line=line):
                folder = self.root / line
                folder.mkdir()
                registry = run_registry.Registry(folder, RUN)
                self.declare(f"web:\n    image: synthetic\n    {line}\n  store:\n    image: synthetic\n")
                entries = run_registry.register_project(registry, self.compose, self.PROJECT, ["web"])
                self.assertEqual({self.WEB}, {entry.name for entry in entries if entry.kind == "container"})

    def test_a_service_that_extends_another_is_refused_and_nothing_is_registered(self) -> None:
        self.declare("web:\n    extends:\n      service: store\n  store:\n    image: synthetic\n    depends_on: [disk]\n  disk:\n    image: synthetic\n")
        with self.assertRaises(ValueError):
            self.register("web")
        self.assertEqual([], self.registry.entries())

    def test_the_container_of_a_dependency_is_read_free_and_marked_before_the_up_is_sent(self) -> None:
        self.register("web")

        def send() -> None:
            loaded = run_registry.Registry.load(self.registry.path)
            self.sent += sorted(entry.name for entry in loaded.entries("container") if loaded.cleared(entry))

        admitted_launch.launch_up(self.registry, self.read, self.PROJECT, ["web"], send)
        self.assertEqual(sorted([self.WEB, self.STORE]), self.sent)
        self.assertTrue(any(self.STORE in words for words in self.engine.commands))

    def test_an_up_whose_dependency_s_name_is_taken_sends_nothing(self) -> None:
        self.register("web")
        self.engine.add("container", self.STORE, "owner=someone-else")
        with self.assertRaises(admitted_launch.NameTaken):
            self.up("web")
        self.assertEqual([], self.sent)
        self.assertIn(("container", self.STORE), self.engine.held)

    def test_the_container_that_the_up_started_through_a_dependency_is_removed_and_read_back(self) -> None:
        self.register("web")
        self.up("web")
        cleaner = run_registry.Cleaner(self.registry, self.engine)
        for entry in [*self.registry.entries("container"), *self.registry.entries("network")]:
            cleaner.remove(entry)
        self.assertNotIn(("container", self.STORE), self.engine.held)
        self.assertTrue(cleaner.read_back())

    def test_the_run_folder_stays_while_the_container_of_a_dependency_is_not_proved_absent(self) -> None:
        folder = run_registry.scratch_folder(self.registry, "synthetic-data", within=self.root)
        self.register("web")
        self.up("web")
        engine, stuck = self.engine, self.STORE

        def docker(words: list[str]) -> tuple[int, str]:
            return (1, "") if words[0] == "rm" and words[-1] == stuck else engine(words)

        cleaner = run_registry.Cleaner(self.registry, docker)
        for entry in self.registry.entries("container"):
            cleaner.remove(entry)
        removed = cleaner.remove(self.registry.entries("folder")[0])
        self.assertIn(stuck, self.engine.running, "the dependency's container still runs")
        self.assertTrue(folder.is_dir(), "the folder that the running container mounts was deleted")
        self.assertFalse(removed)
        self.assertFalse(cleaner.read_back())

    def test_an_up_after_a_dependency_was_recreated_takes_the_dependency_s_new_container(self) -> None:
        self.register("web")
        self.up("web")
        override = self.root / "recreate.yml"

        def recreate() -> None:
            named = str(yaml.safe_load(override.read_text())["services"]["store"]["container_name"])
            self.engine.add("container", named, self.LABEL, running=True)

        admitted_launch.launch_recreate(self.registry, self.read, override, self.PROJECT, "store", recreate)
        admitted_launch.launch_up(self.registry, self.read, self.PROJECT, ["web"], lambda: self.sent.append("again"))
        self.assertEqual(["up", "again"], self.sent)

    def test_a_recreate_without_an_earlier_up_marks_the_containers_of_what_its_service_waits_for(self) -> None:
        self.register("web")
        override = self.root / "recreate.yml"

        def send() -> None:
            loaded = run_registry.Registry.load(self.registry.path)
            self.sent += [entry.name for entry in loaded.entries("container") if loaded.cleared(entry) and entry.name == self.STORE]

        admitted_launch.launch_recreate(self.registry, self.read, override, self.PROJECT, "web", send)
        self.assertEqual([self.STORE], self.sent)

    def test_the_marks_of_a_runner_that_does_not_launch_yet_hold_what_a_link_brings_up(self) -> None:
        definitions = {"web": {"links": ["store:database"]}, "store": {}}
        entries = run_registry.register_compose(self.registry, self.PROJECT, ["web", "store"], [], files=declared_services(self.root, "web", "store"))
        run_registry.sending_services(self.registry, definitions, self.PROJECT, ["web"])
        self.assertTrue(all(self.registry.sent(entry) for entry in entries if entry.kind == "container"))

    @unittest.skipUnless(runner_present("stack_replay"), "the runner is not on this computer")
    def test_the_replay_stack_s_own_up_marks_the_containers_of_what_its_service_waits_for(self) -> None:
        replay: Any = import_runner("stack_replay")
        (self.compose / "compose.yml").write_text(
            "services:\n  kafka:\n    image: synthetic\n  registry:\n    image: synthetic\n  replay:\n    image: synthetic\n    depends_on: [kafka, registry]\n"
        )
        file = self.compose / "compose.yml"

        stack_type = type("Stack", (replay.Stack,), {"STARTED": ("replay",), "ONE_OFFS": (), "compose_file": property(lambda _self: file)})
        record = run_minimal.MinimalRecord(feature="synthetic", slug="synthetic", rerun="none", sources=())
        stack = stack_type(record, self.registry, "synthetic-image", self.root / "landed", self.root / "work" / "run")
        stack.register_project()
        marked: list[str] = []

        def docker(*_: str, **__: Any) -> CompletedProcess[str]:
            loaded = run_registry.Registry.load(self.registry.path)
            marked.extend(entry.name.removeprefix(stack.project) for entry in loaded.entries("container") if loaded.cleared(entry))
            return CompletedProcess([], 0, "", "")

        stack.docker = docker
        stack.profiles = lambda: self.root / "profiles.env"
        stack.engine_apart = self.read
        stack.up("--detach", "replay")
        self.assertEqual(["-kafka-1", "-registry-1", "-replay-1"], sorted(marked))

    @unittest.skipUnless(runner_present("stack_groups"), "the runner is not on this computer")
    def test_the_groups_runner_registers_the_container_of_what_a_link_brings_up(self) -> None:
        runner = import_runner("stack_groups")
        (self.compose / "services").mkdir()
        (self.compose / "services" / "probe.yml").write_text("services:\n  web:\n    links: [store]\n  store:\n    image: synthetic\n")
        groups = runner.Groups.__new__(runner.Groups)
        groups.compose = self.compose
        groups.stack = SimpleNamespace(project=self.PROJECT)
        groups.run = SimpleNamespace(registry=self.registry)
        with mock.patch.object(runner.Groups, "project", self.PROJECT, create=True), mock.patch.object(runner.Groups, "registry", self.registry, create=True):
            entries = groups.register(["web"])
        # The start guard of a group command creates them in the trial project first.
        trial = f"{self.PROJECT}-guardtrial"
        expected = {self.WEB, self.STORE, f"{trial}-web-1", f"{trial}-store-1"}
        self.assertEqual(expected, {entry.name for entry in entries if entry.kind == "container"})


class ComposeOneOffs(Base):
    """The shape of the Spark one-off family (design M4, rule M4.3): a ``docker compose run`` of the run's own project is built from typed values and launches
    through ``launch_one_off``, which reads Compose's resolved model, reads free and marks the network and volumes that the run registered for the project,
    and the Spark slot's ledger takes its pending line only once the job's own process starts."""

    PROJECT = f"synthetic_project-{RUN}-0a1b2c3d"

    def setUp(self) -> None:
        super().setUp()
        self.stubs = self.root / "stubs"
        self.stubs.mkdir(exist_ok=True)
        # The run's context, which the target takes: a launch is admitted only for the daemon of the run record.
        self.context = compose_model.RunContext(path=f"{self.stubs}:/usr/bin:/bin", home=str(self.root), docker=(("DOCKER_HOST", HOST),))
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", self.context))
        self.registered = run_registry.register_compose(
            self.registry, self.PROJECT, ["synthetic"], ["held", "scratch"], files=declared_services(self.root, "synthetic")
        )
        self.world = World(self.PROJECT, model_of(self.PROJECT, volumes=self.volumes(self.PROJECT)))
        self.engine = self.world
        # A program ``docker`` that does nothing, on the path of the run context, so that the job and the slot's reads are real processes.
        self.stub = self.stubs / "docker"
        self.stub.write_text("#!/bin/sh\nexit 0\n")
        self.stub.chmod(0o700)
        self.target = compose_model.ComposeTarget(self.PROJECT, "/synthetic/compose", context=self.context)
        self.job = compose_model.OneOff("spark_synthetic", OWNER)
        self.reads: list[str] = []
        self.sends: list[str] = []

    def volumes(self, project: str) -> dict[str, Any]:
        return {"held": {"name": f"{project}_held"}, "scratch": {"name": f"{project}_scratch"}}

    def reader(self, words: list[str]) -> tuple[int, str, str]:
        self.reads.append(" ".join(words))
        return self.world.answer(words)

    def execute(self, built: compose_model.Built, timeout: float = 60.0) -> tuple[int, str, str]:
        """The helper's own Compose reads, as a stand-in: the words after ``docker`` go to the same engine as the runner's reads."""
        return self.reader(list(built.words[1:]))

    def one_off(self, send: Any = None) -> Any:
        return admitted_launch.launch_one_off(
            self.registry, self.reader, self.target, self.job, send or (lambda _command: self.sends.append("job")), execute=self.execute
        )

    def named(self, kind: str) -> list[run_registry.Entry]:
        return [entry for entry in self.registered if entry.kind == kind]

    def test_the_network_and_volumes_of_the_project_are_read_free_and_marked_before_the_one_off_is_sent(self) -> None:
        made = [*self.named("volume"), *self.named("network")]
        (container,) = self.named("container")
        marked: list[bool] = []
        self.one_off(lambda _command: marked.extend(self.registry.cleared(entry) and self.registry.open_launch(entry) for entry in made))
        self.assertEqual([True, True, True], marked)
        for entry in made:
            self.assertTrue(any(entry.name in words for words in self.reads), entry.name)
        self.assertFalse(self.registry.cleared(container))
        self.assertFalse(any(container.name in words for words in self.reads))

    def test_a_one_off_after_the_project_s_up_reads_no_name_free_again(self) -> None:
        admitted_launch.launch_up(self.registry, self.reader, self.PROJECT, ["synthetic"], lambda: self.sends.append("up"))
        self.reads.clear()
        self.one_off()
        self.assertEqual(["up", "job"], self.sends)
        # What it reads of a name that the run launched before is one presence read (``run_registry.present_labels``: its inspect, which shows whether
        # Compose would recreate it, and the listing that proves it there or absent), never a second, free-name read.
        for entry in [*self.named("volume"), *self.named("network")]:
            with self.subTest(name=entry.name):
                reads = [words.split(" ")[1] for words in self.reads if words.endswith(f" {entry.name}") or f"name={entry.name} " in words]
                self.assertEqual(["inspect", "ls"], reads, self.reads)

    def test_a_taken_name_sends_no_one_off_and_nothing_of_the_project_launches_after_it(self) -> None:
        for entry in (self.named("volume")[1], *self.named("network")):
            with self.subTest(kind=entry.kind):
                self.setUp()
                self.world.add(entry.kind, f"{self.PROJECT}_scratch" if entry.kind == "volume" else f"{self.PROJECT}_default", "owner=someone-else")
                with self.assertRaises(admitted_launch.NameTaken):
                    self.one_off()
                self.world.held.clear()
                with self.assertRaises(admitted_launch.NameTaken):
                    self.one_off()
                self.assertEqual([], self.sends)
                self.assertEqual([], [item.name for item in self.registered if self.registry.cleared(item)])

    def test_a_one_off_of_a_project_that_the_run_never_registered_is_no_launch(self) -> None:
        for project in (f"synthetic_other-{RUN}-0a1b2c3d", self.PROJECT[:-1]):
            target = compose_model.ComposeTarget(project, "/synthetic/compose")
            with self.subTest(project=project), self.assertRaises(ValueError):
                admitted_launch.launch_one_off(self.registry, self.reader, target, self.job, lambda _command: self.sends.append("job"))
        self.assertEqual(([], []), (self.sends, self.reads))

    def test_what_a_one_off_with_a_lost_reply_made_is_removed_by_its_exact_name(self) -> None:
        made = [*self.named("volume"), *self.named("network")]

        def send(_command: Any) -> None:
            for entry in made:
                self.world.add(entry.kind, entry.name, entry.label)
            raise TimeoutExpired(["docker"], 1)

        with self.assertRaises(TimeoutExpired):
            self.one_off(send)
        cleaner = run_registry.Cleaner(self.registry, self.world)
        self.assertEqual([True, True, True], [cleaner.remove(entry) for entry in made])
        self.assertEqual({}, self.world.held)

    def test_a_launch_that_names_nothing_its_command_can_make_is_no_launch(self) -> None:
        with self.assertRaises(ValueError):
            admitted_launch.launch(self.registry, self.reader, [], lambda: self.sends.append("job"))
        self.assertEqual(([], []), (self.sends, self.reads))

    def test_a_service_refused_at_its_up_keeps_the_whole_project_refused(self) -> None:
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m4_refused_"))), RUN)
        first, taken, volume, network = run_registry.register_compose(
            registry, self.PROJECT, ["first", "second"], ["held"], files=declared_services(self.root, "first", "second")
        )
        self.world.model = model_of(self.PROJECT, volumes={"held": {"name": f"{self.PROJECT}_held"}})
        self.world.add("container", taken.name, "owner=someone-else")
        sends: list[str] = []
        admitted_launch.launch_up(registry, self.reader, self.PROJECT, ["first"], lambda: sends.append("first up"))
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch_up(registry, self.reader, self.PROJECT, ["second"], lambda: sends.append("second up"))
        again: dict[str, Any] = {
            "a one-off": lambda send: admitted_launch.launch_one_off(registry, self.reader, self.target, self.job, send, execute=self.execute),
            "the first service's up": partial(admitted_launch.launch_up, registry, self.reader, self.PROJECT, ["first"]),
            "a launch of one name": partial(admitted_launch.launch, registry, self.reader, [volume]),
            "a new one-off container": partial(
                admitted_launch.launch,
                registry,
                self.reader,
                [registry.add("container", f"{self.PROJECT}-extra", f"{run_registry.COMPOSE_LABEL}={self.PROJECT}")],
            ),
        }
        for case, launch in again.items():
            send = (lambda *_, case=case: sends.append(case)) if case == "a one-off" else (lambda case=case: sends.append(case))
            with self.subTest(case=case), self.assertRaises(admitted_launch.NameTaken):
                launch(send)
        self.assertEqual(["first up"], sends)
        # What the run launched before the refusal stays its own to remove.
        self.assertEqual([True, True, True], [registry.cleared(entry) for entry in (first, volume, network)])

    def test_a_refused_name_of_one_project_leaves_another_project_and_the_run_s_own_names_open(self) -> None:
        label = f"{run_registry.COMPOSE_LABEL}={self.PROJECT}"
        taken = self.registry.add("container", f"{self.PROJECT}-taken", label)
        self.world.add("container", taken.name, "owner=someone-else")
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, self.reader, [taken], lambda: self.sends.append("taken"))
        other = f"synthetic_other-{RUN}-0a1b2c3d"
        run_registry.register_compose(self.registry, other, ["synthetic"], [], files=declared_services(self.root, "synthetic"))
        self.world.model = model_of(other, volumes={})
        self.world.project = other
        admitted_launch.launch_one_off(
            self.registry,
            self.reader,
            compose_model.ComposeTarget(other, "/synthetic/compose"),
            self.job,
            lambda _command: self.sends.append("other project"),
            execute=self.execute,
        )
        plain = self.registry.add("container", f"synthetic-{RUN}-plain")
        admitted_launch.launch(self.registry, self.reader, [plain], lambda: self.sends.append("plain"))
        self.assertEqual(["other project", "plain"], self.sends)

    def slot(self, seen: list[tuple[str, int]], *, held: bool = False) -> int:
        """One one-off in the shape of the family, each of its commands a real process, and the job's exit. ``seen`` takes each command with the count of
        pending lines that the journal held once its process had run."""
        spark = import_runner("spark_launch")
        journal = run_registry.Journal(self.root, slot_teardown.JOURNAL_STEPS)
        slots = slot_teardown.SlotLaunches(spark.RUN_OWNER, lambda: journal)

        def pending() -> int:
            return [line.get("step") for line in run_registry.read_lines(journal.path)].count(slot_teardown.PENDING_STEP)

        def send(command: compose_model.Built) -> tuple[int, str, str]:
            def run(words: list[str], timeout: float) -> tuple[int, str, str]:
                # A read of the slot: a real process, a plain Docker read.
                result = run_command(str(self.stub), words[1:], timeout=timeout, env=run_registry.docker_env())
                seen.append(("slot", pending()))
                row = f"{'0' * 64}|running|{'1' * 32}\n" if held else ""
                return result.returncode, row, ""

            def job(built: compose_model.Built, timeout: float) -> tuple[int, str, str]:
                result = compose_model.execute(built, timeout)
                seen.append(("job", pending()))
                return result

            return spark.launch_in_slot(run, command, 30, on_start=slots.sending, start_built=job)  # type: ignore[no-any-return]

        with run_save.stop_rule(), slots.launching():
            reply: tuple[int, str, str] = self.one_off(send)
        return reply[0]

    def test_the_slot_s_ledger_takes_the_pending_line_at_the_job_s_own_start_and_not_at_the_slot_read_before_it(self) -> None:
        seen: list[tuple[str, int]] = []
        self.assertEqual(0, self.slot(seen))
        self.assertEqual([("slot", 0), ("job", 1)], seen[:2])
        self.assertEqual({1}, {count for _, count in seen[1:]})
        self.assertTrue(all(self.registry.cleared(entry) for entry in self.named("volume")))

    def pending_lines(self) -> list[object]:
        return [line.get("step") for line in run_registry.read_lines(self.root / run_registry.JOURNAL_FILE)]

    def test_a_held_slot_sends_no_job_and_leaves_no_one_off_pending(self) -> None:
        seen: list[tuple[str, int]] = []
        with self.assertRaises(spark_slot.SlotBusy):
            self.slot(seen, held=True)
        self.assertEqual(([("slot", 0)], []), (seen, self.pending_lines()))

    def test_a_taken_name_reaches_not_even_the_slot_read_and_leaves_no_one_off_pending(self) -> None:
        self.world.add("network", f"{self.PROJECT}_default", "owner=someone-else")
        seen: list[tuple[str, int]] = []
        with self.assertRaises(admitted_launch.NameTaken):
            self.slot(seen)
        self.assertEqual(([], []), (seen, self.pending_lines()))

    def test_a_job_whose_program_never_started_is_proved_never_sent(self) -> None:
        spark = import_runner("spark_launch")
        journal = run_registry.Journal(self.root, slot_teardown.JOURNAL_STEPS)
        slots = slot_teardown.SlotLaunches(spark.RUN_OWNER, lambda: journal)
        # A program that is found and that the child cannot execute: its process is started, and the start reports that the program never ran.
        broken = self.root / "broken"
        broken.mkdir()
        (broken / "docker").write_text("#!/synthetic/absent\n")
        (broken / "docker").chmod(0o700)
        # The run's one context is the target's: the gate starts a typed command only with the run record's own environment (F5 of round 7).
        context = compose_model.RunContext(path=f"{broken}:/usr/bin:/bin", home=str(self.root), docker=(("DOCKER_HOST", HOST),))
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", context))
        self.target = compose_model.ComposeTarget(self.PROJECT, "/synthetic/compose", context=context)

        def send(command: compose_model.Built) -> tuple[int, str, str]:
            def run(words: list[str], timeout: float) -> tuple[int, str, str]:
                result = run_command(str(self.stub), words[1:], timeout=timeout, env=run_registry.docker_env())
                return result.returncode, "", ""

            return spark.launch_in_slot(run, command, 30, on_start=slots.sending)  # type: ignore[no-any-return]

        with run_save.stop_rule(), self.assertRaises(FileNotFoundError):
            self.one_off(send)
        steps = [line.get("step") for line in run_registry.read_lines(journal.path)]
        self.assertEqual([slot_teardown.PENDING_STEP, slot_teardown.PROVED_STEP], steps)
        self.assertTrue(slots.proved())

    def test_the_shared_spark_launch_refuses_a_command_that_can_start_dependencies(self) -> None:
        spark = import_runner("spark_launch")
        ran: list[list[str]] = []

        def run(words: list[str], timeout: float) -> tuple[int, str, str]:
            ran.append(words)
            return 0, "", ""

        with self.assertRaises(ValueError):
            spark.launch_in_slot(run, ["docker", "compose", "run", *spark.slot_words(), "spark_synthetic"], 30)
        self.assertEqual([], ran)


# Each form of a Compose one-off that a runner not moved yet writes by hand, with whether it starts no dependency, written by hand from how Compose reads it:
# its option parsing stops at the service name (an option after it is the job's argument), a value-taking option takes the next word whatever it looks like,
# a boolean option takes a value only attached (``=``) and the last of a repeated option wins.
ONE_OFF_FORMS = {
    "before the service": (["--no-deps", "spark_synthetic"], True),
    "attached true": (["--no-deps=true", "spark_synthetic"], True),
    "attached false": (["--no-deps=false", "spark_synthetic"], False),
    "false, then true": (["--no-deps=false", "--no-deps", "spark_synthetic"], True),
    "true, then false": (["--no-deps", "--no-deps=false", "spark_synthetic"], False),
    "after the service": (["spark_synthetic", "--no-deps"], False),
    "after the service and a job argument": (["spark_synthetic", "-m", "job", "--no-deps"], False),
    "as the value of a long option": (["--name", "--no-deps", "spark_synthetic"], False),
    "as the value of a short option": (["-e", "--no-deps", "spark_synthetic"], False),
    "after the terminator": (["--", "spark_synthetic", "--no-deps"], False),
    "before the terminator": (["--no-deps", "--", "spark_synthetic"], True),
    "after a cluster of flags": (["-Td", "--no-deps", "spark_synthetic"], True),
    "after an environment value": (["-e", "A=b", "--no-deps", "spark_synthetic"], True),
    "after an attached environment value": (["-eA=b", "--no-deps", "spark_synthetic"], True),
}


class ComposeOptionOrder(Base):
    """The shared Spark launch reads the options of a command that a runner not moved yet writes by hand in Compose's own order, so it agrees with Compose on
    every form (round 5). A command that the helper builds (rule M4.3) holds ``--no-deps`` by construction."""

    def test_the_shared_spark_launch_agrees_with_compose_on_which_forms_start_no_dependency(self) -> None:
        spark = import_runner("spark_launch")
        for case, (words, effective) in ONE_OFF_FORMS.items():
            ran: list[list[str]] = []

            def run(arguments: list[str], _timeout: float, ran: list[list[str]] = ran) -> tuple[int, str, str]:
                ran.append(arguments)
                return 0, "", ""

            try:
                spark.launch_in_slot(run, ["docker", "compose", "run", *words], 30)
                outcome = True
            except ValueError:
                outcome = False
            with self.subTest(case=case):
                self.assertEqual(effective, outcome)
            if not effective:
                self.assertEqual([], ran, "a command that can start a dependency is never sent")


class SealedDuringReads(Base):
    """Class of round 5: nothing is sent after the registry is sealed, whichever launch function sends and whatever read the seal came during."""

    def test_no_launch_function_sends_after_a_seal_that_came_during_its_reads(self) -> None:
        def launch(registry: run_registry.Registry, project: str, read: Any, send: Any) -> Any:
            return admitted_launch.launch(registry, read, [registry.add("container", f"{project}-one")], lambda: send())

        def launch_up(registry: run_registry.Registry, project: str, read: Any, send: Any) -> Any:
            run_registry.register_compose(registry, project, ["synthetic"], ["held"], files=declared_services(self.root, "synthetic"))
            return admitted_launch.launch_up(registry, read, project, ["synthetic"], lambda: send())

        def launch_one_off(registry: run_registry.Registry, project: str, read: Any, send: Any) -> Any:
            run_registry.register_compose(registry, project, ["synthetic"], ["held"], files=declared_services(self.root, "synthetic"))
            target = compose_model.ComposeTarget(project, "/synthetic/compose")
            return admitted_launch.launch_one_off(
                registry,
                read,
                target,
                compose_model.OneOff("spark_synthetic", OWNER),
                lambda _command: send(),
                execute=lambda built, timeout=60.0: read(list(built.words[1:])),
            )

        def launch_recreate(registry: run_registry.Registry, project: str, read: Any, send: Any) -> Any:
            run_registry.register_compose(registry, project, ["synthetic"], ["held"], files=declared_services(self.root, "synthetic"))
            return admitted_launch.launch_recreate(registry, read, self.root / "override.yml", project, "synthetic", lambda: send())

        def launch_again(registry: run_registry.Registry, project: str, read: Any, send: Any) -> Any:
            entry = registry.add("container", f"{project}-again")
            admitted_launch.launch(registry, lambda words: (*Engine()(words), ""), [entry], lambda: None)
            return admitted_launch.launch_again(registry, read, [entry], lambda: send())

        def launch_deployed_one_off(registry: run_registry.Registry, project: str, read: Any, send: Any) -> Any:
            target = compose_model.ComposeTarget(project, "/synthetic/compose")
            return admitted_launch.launch_deployed_one_off(
                registry,
                read,
                target,
                compose_model.OneOff("spark_synthetic", OWNER),
                lambda _command: send(),
                execute=lambda built, timeout=60.0: read(list(built.words[1:])),
            )

        paths = [launch, launch_up, launch_one_off, launch_recreate, launch_again, launch_deployed_one_off]
        for path in paths:
            registry = run_registry.Registry(Path(tempfile.mkdtemp(dir=self.root)), RUN)
            project = run_registry.launch_name(registry, "synthetic-sealed")
            engine = World(project, model_of(project, volumes={"held": {"name": f"{project}_held"}}))
            engine.add("network", f"{project}_default", f"{run_registry.COMPOSE_LABEL}={project}")
            engine.add("volume", f"{project}_held", f"{run_registry.COMPOSE_LABEL}={project}")
            sent: list[str] = []

            def sealing(words: list[str], registry: run_registry.Registry = registry, engine: World = engine) -> tuple[int, str, str]:
                registry.seal()
                return engine.answer(words)

            with self.subTest(path=path.__name__), self.assertRaises(run_registry.RegistrySealed):
                path(registry, project, sealing, partial(sent.append, "job"))
            self.assertEqual([], sent, path.__name__)


class SourceGate(unittest.TestCase):
    """The scan flags a launch whose command runs before the launch call (an eager ``send``), and the lists of exceptions go stale when a listed runner is
    gone as when its line is no longer flagged."""

    def test_an_eager_send_is_flagged_and_a_deferred_one_passes(self) -> None:
        eager = "def go(registry, read, entry, docker):\n    return launch(registry, read, [entry], send=docker('run', entry.name))\n"
        positional = "def go(registry, read, entry, docker):\n    return launch(registry, read, [entry], docker('run', entry.name))\n"
        deferred = "def go(registry, read, entry, docker):\n    return launch(registry, read, [entry], lambda: docker('run', entry.name))\n"
        partial = "def go(registry, read, entry, docker):\n    return launch(registry, read, [entry], functools.partial(docker, 'run', entry.name))\n"
        self.assertEqual(([2], [2], [], []), tuple(launch_scan.unlaunched(source) for source in (eager, positional, deferred, partial)))

    def test_a_send_that_python_runs_while_it_builds_the_arguments_is_flagged(self) -> None:
        head = "def go(registry, read, entry, docker, ignore, run_now):\n"
        words = "docker.compose('compose', 'run', '--no-deps', entry.name)"
        call = "    return launch(registry, read, [entry], {})\n"
        eager = {
            "a call as a partial's argument": f"partial(ignore, {words})",
            "a call as a partial's keyword": f"partial(ignore, result={words})",
            "a call in a list of a partial": f"functools.partial(ignore, [{words}])",
            "a lambda's default": f"lambda result={words}: result",
            "a lambda's keyword default": f"lambda *, result={words}: result",
            "a lambda that is called at once": f"partial(ignore, (lambda: {words})())",
            "a lambda that another call runs at once": f"partial(ignore, run_now(lambda: {words}))",
            "a call around the send": f"run_now(lambda: {words})",
        }
        for case, send in eager.items():
            with self.subTest(case=case):
                self.assertEqual([2], launch_scan.unlaunched(head + call.format(send)))
        bound = f"{head}    done = {words}\n    return launch(registry, read, [entry], lambda: done)\n"
        with self.subTest(case="a call bound to a name before the launch"):
            self.assertEqual([2], launch_scan.unlaunched(bound))
        deferred = {
            "the partial's own words": "partial(docker, 'run', entry.name)",
            "a list of words as a partial's argument": "partial(docker, ['run', entry.name])",
            "a lambda's body": f"lambda: {words}",
            "a lambda given to a partial": f"partial(ignore, lambda: {words})",
            "a call in a lambda's body that calls at once": f"lambda: run_now(lambda: {words})",
        }
        for case, send in deferred.items():
            with self.subTest(case=case):
                self.assertEqual([], launch_scan.unlaunched(head + call.format(send)))

    def test_an_eager_call_whose_reply_crosses_a_helper_boundary_is_flagged(self) -> None:
        wrapper = "def admitted(send):\n    return launch(registry, read, entries, send)\n\ndef go():\n    return admitted({})\n"
        words = "'compose', 'run', '--no-deps', 'spark_bronze'"
        runs_it = "\ndef docker(*words):\n    return run(words)\n"
        makes_a_maker = "\ndef docker(*words):\n    return lambda: run(words)\n"
        flagged = {
            "a call of the runner's docker": (f"docker({words})", ""),
            "a call of a method": (f"self.docker({words})", ""),
            "a call, unpacked": (f"*docker({words})", ""),
            "a call of a function of the module that runs the command": (f"docker({words})", runs_it),
        }
        for case, (argument, preface) in flagged.items():
            with self.subTest(case=case):
                self.assertEqual([5], launch_scan.unlaunched(wrapper.format(argument) + preface))
        passed = {
            "a list of words": (f"[{words}]", ""),
            "words in a tuple": (f"({words},)", ""),
            "a call of a function of the module that makes a deferred maker": (f"docker({words})", makes_a_maker),
        }
        for case, (argument, preface) in passed.items():
            with self.subTest(case=case):
                self.assertEqual([], launch_scan.unlaunched(wrapper.format(argument) + preface))

    def test_a_helper_that_runs_a_command_and_then_returns_a_lambda_does_not_defer_the_command_it_was_given(self) -> None:
        source = (
            "def docker(*words):\n"
            "    record(words)\n"
            "    return lambda: None\n\n"
            "def admitted(send):\n"
            "    return launch(registry, read, entries, send)\n\n"
            "def go():\n"
            "    return admitted(docker('compose', 'run', '--no-deps', 'spark_synthetic'))\n"
        )
        self.assertEqual([9], launch_scan.unlaunched(source))

    def test_a_runner_on_typed_launches_writes_no_compose_run_words_at_all(self) -> None:
        found = {
            "a list": "command = [*self.compose, 'run', '--no-deps', service]\n",
            "a list in a send": "launch_one_off(registry, read, target, one_off, lambda: launch_in_slot(run, ['docker', 'compose', 'run', service], 9))\n",
            "a call of a Compose helper": "self.compose_run('run', '--no-deps', service)\n",
            "a call with the options of a one-off": "docker('compose', '--env-file', env, 'run', '--no-deps', service)\n",
            "an unpacked service before the dependency option": "def go(args):\n    return compose_run('run', *args, '--no-deps')\n",
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertEqual([2 if source.startswith("def ") else 1], launch_scan.free_form_runs(source))
        passed = {
            "the typed launch": (
                "def go(registry, read, target, one_off, run):\n"
                "    return launch_one_off(registry, read, target, one_off, lambda command: launch_in_slot(run, command, 9))\n"
            ),
            "a docker run": "command = ['docker', 'run', '--name', name, image]\n",
            "a compose up": "words = ['up', '--detach', service]\n",
            "the verb in a record's text": "expect('run', 'protected execution', 'the job ran')\n",
        }
        for case, source in passed.items():
            with self.subTest(case=case):
                self.assertEqual([], launch_scan.free_form_runs(source))

    def test_every_compose_one_off_of_a_runner_on_the_one_launch_path_is_typed_but_where_listed(self) -> None:
        found: dict[str, list[int]] = {}
        listed: set[tuple[str, str]] = set()
        for path in sorted(test_launch_names.E2E.glob("*.py")):
            if path.stem in test_launch_names.NOT_MIGRATED:
                continue
            text = path.read_text()
            for line in launch_scan.free_form_runs(text):
                key = (path.stem, test_launch_names.flagged_text(text.splitlines(), line))
                if key in test_launch_names.FREE_FORM_ONE_OFFS:
                    listed.add(key)
                else:
                    found.setdefault(path.stem, []).append(line)
        self.assertEqual({}, found, "a Compose one-off written as free-form words in a runner on the one launch path")
        # A checkout of the tracked runners only has none of the ignored listed runners: a listed line is stale only where its runner is.
        present = {path.stem for path in test_launch_names.E2E.glob("*.py")}
        self.assertEqual({key for key in test_launch_names.FREE_FORM_ONE_OFFS if key[0] in present}, listed, "a listed line is no longer there")

    GATE = "test_every_compose_one_off_of_a_runner_on_the_one_launch_path_is_typed_but_where_listed"
    LISTED_LINE = 'sent = [*self.compose_words(*files, flags=flags), "run", "--name", entry.name]'

    def gate_in(self, runners: dict[str, str]) -> unittest.TestResult:
        """The free-form gate run on a folder of runners: the four tracked ones, which every checkout holds, and ``runners`` (name and source)."""
        target = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m4_gate_")))
        for name in ("__init__", "commit_guards", "deadline", "run_record"):
            shutil.copyfile(test_launch_names.E2E / f"{name}.py", target / f"{name}.py")
        for name, source in runners.items():
            (target / f"{name}.py").write_text(source)
        result = unittest.TestResult()
        with mock.patch.object(test_launch_names, "E2E", target):
            SourceGate(self.GATE).run(result)
        return result

    def test_the_free_form_gate_holds_in_a_checkout_of_the_tracked_runners_only(self) -> None:
        result = self.gate_in({})
        self.assertEqual(([], []), (result.failures, result.errors))

    def test_the_free_form_gate_still_finds_a_stale_exception_when_its_runner_is_there(self) -> None:
        result = self.gate_in({"stack_replay": "command = ['docker', 'compose', 'up', name]\n"})
        self.assertEqual((1, 0), (len(result.failures), len(result.errors)))
        self.assertIn("a listed line is no longer there", result.failures[0][1])

    def test_the_free_form_gate_accepts_a_listed_exception_that_is_still_there(self) -> None:
        result = self.gate_in({"stack_replay": f"def one_off(self, files, entry):\n    {self.LISTED_LINE}\n"})
        self.assertEqual(([], []), (result.failures, result.errors))

    def test_the_free_form_gate_names_a_one_off_that_is_not_listed(self) -> None:
        result = self.gate_in({"stack_replay": f"def one_off(self, files, entry):\n    {self.LISTED_LINE}\n    other = [*self.compose, 'run', service]\n"})
        self.assertEqual((1, 0), (len(result.failures), len(result.errors)))
        self.assertIn("a Compose one-off written as free-form words", result.failures[0][1])

    def test_a_listed_runner_that_is_not_in_the_checkout_has_nothing_to_check_and_a_present_one_still_fails_when_its_line_is_gone(self) -> None:
        target = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m4_sources_")))
        for path in test_launch_names.E2E.glob("*.py"):
            if path.stem not in {"bronze_decode", "deployed_faults"}:
                shutil.copyfile(path, target / path.name)
        result = unittest.TestResult()
        with mock.patch.object(test_launch_names, "E2E", target):
            test_launch_names.RunnerSources("test_each_listed_runner_and_line_is_still_flagged").run(result)
        self.assertEqual(([], []), (result.failures, result.errors))
        (target / "deployed_faults.py").write_text("TRINO_RECREATE = ()\n")
        result = unittest.TestResult()
        with mock.patch.object(test_launch_names, "E2E", target):
            test_launch_names.RunnerSources("test_each_listed_runner_and_line_is_still_flagged").run(result)
        self.assertEqual(1, len(result.failures))
        self.assertIn("a listed line is no longer flagged", result.failures[0][1])


# The project of a target that a case opens the counted launch with: only its daemon is checked.
PROJECT_OF_THE_GUARD = f"synthetic_guard-{RUN}-0a1b2c3d"


class UnreadablePresence(Base):
    """Low of M4.4 round 1: an unreadable label or a failed listing is never proof of absence or of presence, for a resource that a launch may find gone
    (``check_present(may_be_gone=True)``) as for a kept name (``Cleaner.present``)."""

    NAME = f"synthetic-{RUN}_held"
    MISSING = f"Error response from daemon: No such volume: synthetic-{RUN}_held\n"

    def reader(self, inspect: tuple[int, str, str], listing: tuple[int, str, str]) -> Any:
        return lambda words: inspect if words[1:2] == ["inspect"] else listing

    def check(self, read: Any, *, may_be_gone: bool) -> None:
        with admitted_launch.admitting(self.registry, compose_model.ComposeTarget(PROJECT_OF_THE_GUARD, "/synthetic/compose"), ()):
            admitted_launch.check_present(read, compose_model.Resource("volume", "held", self.NAME, False, {}), may_be_gone=may_be_gone)

    def test_an_unreadable_label_or_a_failed_listing_refuses_even_a_resource_that_may_be_gone(self) -> None:
        clean = (0, f"{self.NAME}\n", "")
        unreadable = {
            "a label reply that is no JSON": ((0, "synthetic garbled\n", ""), clean),
            "a label reply cut before its line break": ((0, '{"a": "b"}', ""), clean),
            "a label reply with an error text": ((0, "{}\n", WARNING), clean),
            "a label reply with no object": ((0, "[]\n", ""), clean),
            "a missing name and a listing that failed": ((1, "", self.MISSING), (1, "", "")),
            "a missing name and a listing with an error text": ((1, "", self.MISSING), (0, "", WARNING)),
            "a missing name and a listing cut before its line break": ((1, "", self.MISSING), (0, self.NAME, "")),
            "a missing name and a listing of another form": ((1, "", self.MISSING), (0, "synthetic other name\n", "")),
            "a whole label reply and a listing that failed": ((0, "{}\n", ""), (1, "", "")),
        }
        for case, (labels, listing) in unreadable.items():
            for may_be_gone in (True, False):
                with self.subTest(case=case, may_be_gone=may_be_gone), self.assertRaises(admitted_launch.ResourceMissing):
                    self.check(self.reader(labels, listing), may_be_gone=may_be_gone)

    def test_a_resource_proved_absent_passes_only_where_it_may_be_gone_and_one_proved_there_passes(self) -> None:
        absent = self.reader((1, "", self.MISSING), (0, "", ""))
        self.check(absent, may_be_gone=True)
        with self.assertRaises(admitted_launch.ResourceMissing):
            self.check(absent, may_be_gone=False)
        there = self.reader((0, "{}\n", ""), (0, f"{self.NAME}\n", ""))
        for may_be_gone in (True, False):
            self.check(there, may_be_gone=may_be_gone)

    def test_a_kept_name_whose_label_reply_is_not_whole_is_not_shown_there(self) -> None:
        entry = self.registry.add("container", run_registry.launch_name(self.registry, "synthetic-kept"))
        admitted_launch.launch(self.registry, self.read, [entry], lambda: None)
        for case, labels in {"no JSON": "synthetic garbled\n", "no object": "[]\n", "a key twice": '{"a": "b", "a": "c"}\n'}.items():

            def reader(words: list[str], labels: str = labels) -> tuple[int, str, str]:
                if words[1:2] == ["inspect"]:
                    return 0, labels, ""
                return (0, "", "") if "status=running" in words else (0, f"{entry.name}\n", "")

            with self.subTest(case=case):
                cleaner = run_registry.Cleaner(self.registry, run_registry.TwoStreams(reader))
                self.assertFalse(cleaner.present(entry))

        def whole(words: list[str]) -> tuple[int, str, str]:
            if words[1:2] == ["inspect"]:
                return 0, "{}\n", ""
            return (0, "", "") if "status=running" in words else (0, f"{entry.name}\n", "")

        self.assertTrue(run_registry.Cleaner(self.registry, run_registry.TwoStreams(whole)).present(entry))


class SeamScan(unittest.TestCase):
    """Low of M4.4 round 1: a runner passes no executor of its own to a launch (``execute=``, ``start_built=``), so every Compose command of a launch starts
    with exactly the target's closed environment (rule M4.4)."""

    def test_each_form_that_replaces_the_executor_of_a_launch_is_flagged(self) -> None:
        found = {
            "an up with its own executor": "launch_up(registry, read, project, services, send, target=target, execute=fake)\n",
            "a one-off with its own executor": "admitted_launch.launch_one_off(registry, read, target, one_off, send, execute=fake)\n",
            "a deployed one-off with its own executor": "launch_deployed_one_off(registry, read, target, one_off, send, execute=fake)\n",
            "a slot launch with its own starter": "launch_in_slot(run, command, 9, start_built=fake)\n",
            "a partial that holds an executor": "go = functools.partial(launch_one_off, execute=fake)\n",
            "options unpacked into a launch": "launch_up(registry, read, project, services, send, **options)\n",
            "options unpacked into a slot launch": "spark_launch.launch_in_slot(run, command, 9, **options)\n",
            "the executor replaced on its module": "compose_model.execute = fake\n",
            "the starter replaced on its module": "spark_launch.start_built = fake\n",
            "the executor replaced by setattr": "setattr(compose_model, 'execute', fake)\n",
            "the executor patched": "mock.patch.object(compose_model, 'execute', fake)\n",
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertEqual([1], launch_scan.seam_overrides(source))
        passed = {
            "a typed launch": "launch_one_off(registry, read, target, one_off, lambda command: launch_in_slot(run, command, 9))\n",
            "the executor called": "code, out, err = compose_model.execute(built)\n",
            "an argument of another name": "launch_in_slot(run, command, 9, on_start=pend)\n",
            "options unpacked into another call": "record.check(*words, **flags)\n",
        }
        for case, source in passed.items():
            with self.subTest(case=case):
                self.assertEqual([], launch_scan.seam_overrides(source))

    def test_no_runner_replaces_the_executor_of_a_launch(self) -> None:
        found = {path.stem: launch_scan.seam_overrides(path.read_text()) for path in sorted(test_launch_names.E2E.glob("*.py"))}
        self.assertEqual({}, {stem: lines for stem, lines in found.items() if lines})


class CapacityAfterFailedStart(Base):
    """Low of M4.2 item 2: a target whose start exits with Docker's own failure (125: the container was made and did not start, or the create failed) ends
    the capacity case before the sampler, which would read beside no running container of the run."""

    def test_a_target_whose_start_failed_ends_the_case_before_the_sampler(self) -> None:
        capacity = import_runner("capacity_probe")
        for code in (125, 1, 127):
            with self.subTest(code=code):
                registry = run_registry.Registry(Path(tempfile.mkdtemp(dir=self.root)), RUN)
                record = run_minimal.MinimalRecord(feature="synthetic", slug="capacity_sampler", rerun="none", sources=())
                run = SimpleNamespace(token=RUN, registry=registry, record=record)
                called: list[str] = []

                def command(program: str, words: list[str], code: int = code, called: list[str] = called, **_: Any) -> CompletedProcess[str]:
                    if program == "docker" and words[1:2] == ["inspect"]:
                        return CompletedProcess(words, 1, "", "Error response from daemon: No such container: x\n")
                    if program == "docker" and words[:1] == ["ps"]:
                        return CompletedProcess(words, 0, "", "")
                    if program == "docker" and words[:1] == ["run"]:
                        return CompletedProcess(words, code, "", "")
                    called.append(program)
                    raise TimeoutExpired("synthetic sampler", 1)

                with mock.patch.object(capacity, "run_command", bare(command)):
                    capacity.run_cases(run, self.root)
                self.assertEqual([], called)
                self.assertEqual([("the target container", False)], [(item.case, item.passed) for item in record.observations])


TRUE = shutil.which("true") or "/usr/bin/true"


def cut_after_start() -> None:
    """A send whose command started and lost its answer: a client that its deadline ended."""
    run_command(TRUE, [], timeout=30)
    raise TimeoutExpired("synthetic launch", 1)


class LaunchLedger(Base):
    """Finding H1 of the M4 review and rule M4.2: each launch of a run is pending on disk before its command is sent and ends with a confirmed state (its own
    answer, a command that never started, or a cut command whose names were seen and then proved absent); the cleanup is inconclusive until every launch
    ended so, in this process and in a later teardown that loads the registry."""

    def entry(self, stem: str = "synthetic-ledger") -> run_registry.Entry:
        return self.registry.add("container", run_registry.launch_name(self.registry, stem))

    def cleaner(self) -> run_registry.Cleaner:
        return run_registry.Cleaner(self.registry, self.engine)

    def lines(self, event: str) -> list[dict[str, Any]]:
        return [line for line in run_registry.read_lines(self.registry.path) if line.get("event") == event]

    def test_a_launch_is_pending_on_disk_before_its_command_is_sent_and_ends_with_its_own_answer(self) -> None:
        entry = self.entry()
        seen: list[list[dict[str, Any]]] = []
        admitted_launch.launch(self.registry, self.read, [entry], lambda: seen.append(self.lines("launch")))
        self.assertEqual([[{"event": "launch", "launch": 1, "numbers": [entry.number]}]], seen)
        self.assertEqual([{"event": "outcome", "launch": 1, "state": "returned"}], self.lines("outcome"))
        self.assertEqual([], self.registry.unsettled_launches())
        self.assertTrue(self.registry.whole())

    def test_a_cut_launch_whose_name_reads_absent_leaves_the_cleanup_inconclusive(self) -> None:
        entry = self.entry()
        with self.assertRaises(TimeoutExpired):
            admitted_launch.launch(self.registry, self.read, [entry], cut_after_start)
        cleaner = self.cleaner()
        cleaner.remove(entry)
        self.assertIn(entry, self.registry.unresolved())
        # The read-back runs on a sealed registry, as a run's finalization seals it: it launches nothing, so it adds no launch to the ledger.
        self.registry.seal()
        self.assertFalse(cleaner.read_back())
        # The cut launch is lost; the sweep's reads of its name are the second launch of the ledger (``Cleaner.remove_unsettled``), which came back.
        self.assertEqual(
            [{"event": "outcome", "launch": 1, "state": "lost"}, {"event": "outcome", "launch": 2, "state": "returned"}],
            self.lines("outcome"),
        )

    def test_a_launch_whose_client_a_signal_ended_is_lost(self) -> None:
        for code in (-9, -15):
            with self.subTest(code=code):
                self.setUp()
                entry = self.entry()

                def ended(code: int = code) -> CompletedProcess[str]:
                    run_command(TRUE, [], timeout=30)
                    return CompletedProcess(["synthetic"], code, "", "")

                admitted_launch.launch(self.registry, self.read, [entry], ended)
                self.registry.seal()
                self.assertFalse(self.cleaner().read_back())
                self.assertEqual(["lost"], [line["state"] for line in self.lines("outcome")])

    def test_a_launch_whose_transport_lost_its_answer_is_lost_where_the_runner_names_that_code(self) -> None:
        for reply, lost, state in (((255, "", ""), 255, "lost"), ((255, "", ""), None, "returned"), ((1, "", ""), 255, "returned")):
            with self.subTest(reply=reply[0], lost=lost):
                self.setUp()
                entry = self.entry()

                def over_ssh(reply: tuple[int, str, str] = reply) -> tuple[int, str, str]:
                    run_command(TRUE, [], timeout=30)
                    return reply

                admitted_launch.launch(self.registry, self.read, [entry], over_ssh, lost=lost)
                self.assertEqual([state], [line["state"] for line in self.lines("outcome")])

    def test_a_cut_launch_whose_name_was_seen_and_then_removed_is_settled(self) -> None:
        entry = self.entry()

        def made_then_cut() -> None:
            self.engine.add("container", entry.name, entry.label)
            cut_after_start()

        with self.assertRaises(TimeoutExpired):
            admitted_launch.launch(self.registry, self.read, [entry], made_then_cut)
        cleaner = self.cleaner()
        self.assertTrue(cleaner.remove(entry))
        self.assertEqual([], self.registry.unsettled_launches())
        self.assertTrue(cleaner.read_back())
        self.assertEqual([{"event": "gone", "number": entry.number}], self.lines("gone"))
        self.assertTrue(self.registry.whole())

    def test_a_later_teardown_finds_a_launch_that_was_pending_or_lost(self) -> None:
        entry = self.entry()
        crash = self.root / "crash"
        crash.mkdir()

        def copy_then_cut() -> None:
            shutil.copyfile(self.registry.path, crash / run_registry.REGISTRY_FILE)
            cut_after_start()

        with self.assertRaises(TimeoutExpired):
            admitted_launch.launch(self.registry, self.read, [entry], copy_then_cut)
        for case, path in {"a crash during the send": crash / run_registry.REGISTRY_FILE, "a cut send": self.registry.path}.items():
            with self.subTest(case=case):
                loaded = run_registry.Registry.load(path)
                (found,) = loaded.entries("container")
                self.assertIn(found, loaded.unresolved())
                self.assertFalse(run_registry.Cleaner(loaded, Engine()).read_back())

    def test_a_send_that_started_no_process_that_can_create_sent_nothing(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m4_ledger_bin_")))
        docker = folder / "docker"
        docker.write_text("#!/bin/sh\nexit 0\n")
        docker.chmod(0o700)

        def refused_before_start() -> None:
            raise ValueError("synthetic refusal before the start")

        def read_then_refused() -> None:
            run_command(str(docker), ["container", "ls"], timeout=30, env=run_registry.docker_env())
            raise spark_slot.SlotBusy("synthetic slot taken")

        for send in (refused_before_start, read_then_refused):
            with self.subTest(send=send.__name__):
                self.setUp()
                entry = self.entry()
                with self.assertRaises((ValueError, spark_slot.SlotBusy)):
                    admitted_launch.launch(self.registry, self.read, [entry], send)
                self.assertEqual(["unstarted"], [line["state"] for line in self.lines("outcome")])
                self.assertTrue(self.cleaner().read_back())

    def test_a_process_of_a_launch_opened_inside_the_send_counts_as_started(self) -> None:
        entry = self.entry()
        with self.assertRaises(TimeoutExpired):
            admitted_launch.launch(self.registry, self.read, [entry], lambda: admitted_launch.dispatched(lambda: None, cut_after_start))
        self.assertEqual(["lost"], [line["state"] for line in self.lines("outcome")])

    def test_a_pending_line_that_cannot_be_written_sends_nothing(self) -> None:
        entry = self.entry()
        write = run_registry.append_line
        sent: list[str] = []

        def failing(path: Path, document: dict[str, object]) -> None:
            if document.get("event") == "launch":
                raise OSError("synthetic full disk")
            write(path, document)

        with mock.patch.object(run_registry, "append_line", failing), self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch(self.registry, self.read, [entry], lambda: sent.append("job"))
        self.assertEqual([], sent)
        self.assertTrue(admitted_launch.settled(0))

    def test_the_run_s_own_data_stays_while_a_launch_is_unsettled(self) -> None:
        entry = self.entry()
        folder = run_registry.scratch_folder(self.registry, "synthetic_data", within=self.root)
        with self.assertRaises(TimeoutExpired):
            admitted_launch.launch(self.registry, self.read, [entry], cut_after_start)
        (folder_entry,) = self.registry.entries("folder")
        cleaner = self.cleaner()
        cleaner.remove(entry)
        self.assertFalse(cleaner.remove(folder_entry))
        self.assertTrue(folder.is_dir())

    def test_a_cut_launch_of_no_name_leaves_the_cleanup_inconclusive_and_the_record_says_so(self) -> None:
        record = run_minimal.MinimalRecord(feature="synthetic", slug="capacity_sampler", rerun="none", sources=())
        state = run_minimal.MinimalRun(record, self.root / "runs", token=RUN)
        state.start()
        with self.assertRaises(TimeoutExpired):
            admitted_launch.counted(state.registry, (), cut_after_start)
        cleaner = run_registry.Cleaner(state.registry, self.engine)
        self.assertFalse(cleaner.read_back(), "the shared cleaner's own read-back is not clean while a launch is unsettled")
        with run_save.stop_rule() as controller, mock.patch.object(run_minimal, "save", return_value=1):
            run_minimal.finalize(controller, state, None, cleaner.read_back, lambda: False)
        self.assertEqual(run_minimal.LEFT, record.cleanup)
        self.assertIn(run_minimal.UNSETTLED_LAUNCH, [observation.case for observation in record.observations])

    def test_a_reloaded_registry_settles_nothing_of_a_launch_that_has_no_outcome_yet(self) -> None:
        """Fix round 2, High: a teardown that loads the registry while a launch has no outcome line (its process may still run) removes none of its names,
        keeps the run's data and is not clean, whatever a listing shows."""
        entry = self.entry()
        folder = run_registry.scratch_folder(self.registry, "synthetic_data", within=self.root)
        found: dict[str, object] = {}

        def appears_then_teardown_reloads() -> None:
            run_command(TRUE, [], timeout=30)
            self.engine.add("container", entry.name, entry.label, running=True)
            reloaded = run_registry.Registry.load(self.registry.path)
            (container,) = reloaded.entries("container")
            (data,) = reloaded.entries("folder")
            cleaner = run_registry.Cleaner(reloaded, self.engine)
            found.update(
                container_removed=cleaner.remove(container),
                data_removed=cleaner.remove(data),
                settled=not reloaded.unsettled_launches(),
                clean=cleaner.read_back(),
                gone_lines=[line for line in run_registry.read_lines(self.registry.path) if line.get("event") == "gone"],
            )

        admitted_launch.launch(self.registry, self.read, [entry], appears_then_teardown_reloads)
        self.assertEqual({"container_removed": False, "data_removed": False, "settled": False, "clean": False, "gone_lines": []}, found)
        self.assertIn(("container", entry.name), self.engine.held)
        self.assertTrue(folder.is_dir())

    def test_a_proof_of_absence_from_before_the_outcome_settles_no_lost_launch(self) -> None:
        """Fix round 2, High: a launch settles only by a read that proved its names absent after its outcome line, in this process and in the file."""
        entry = self.entry()

        def gone_too_early() -> None:
            run_command(TRUE, [], timeout=30)
            self.registry.seen_gone(entry)
            raise TimeoutExpired("synthetic launch", 1)

        with self.assertRaises(TimeoutExpired):
            admitted_launch.launch(self.registry, self.read, [entry], gone_too_early)
        self.assertEqual([1], self.registry.unsettled_launches())
        self.assertEqual([1], run_registry.Registry.load(self.registry.path).unsettled_launches())
        self.assertTrue(self.registry.whole())

    def test_an_unsettled_launch_fails_the_read_back_whatever_the_runner_s_read_back_says(self) -> None:
        """Fix round 2, Medium: the cleanup answer and the read-back step are not clean while a launch is unsettled, also when the runner's own read-back
        returns true."""
        record = run_minimal.MinimalRecord(feature="synthetic", slug="capacity_sampler", rerun="none", sources=())
        state = run_minimal.MinimalRun(record, self.root / "runs", token=RUN)
        state.start()
        entry = state.registry.add("container", run_registry.launch_name(state.registry, "synthetic-cut"))

        def ended_by_a_signal() -> CompletedProcess[str]:
            run_command(TRUE, [], timeout=30)
            return CompletedProcess(["synthetic"], -15, "", "")

        admitted_launch.launch(state.registry, self.read, [entry], ended_by_a_signal)
        with run_save.stop_rule() as controller, mock.patch.object(run_minimal, "save", return_value=1):
            run_minimal.finalize(controller, state, None, lambda: True, lambda: False)
        flags = {observation.case: observation.passed for observation in record.observations}
        self.assertEqual((run_minimal.LEFT, False, False), (record.cleanup, flags.get(run_minimal.READ_BACK), flags.get(run_minimal.UNSETTLED_LAUNCH)))

    def test_a_launch_that_names_one_entry_twice_writes_and_sends_nothing(self) -> None:
        """Fix round 2, Low: the entry list is checked before the ledger line and the send."""
        entry = self.entry()
        sent: list[bool] = []
        with self.assertRaises(ValueError):
            admitted_launch.launch(self.registry, self.read, [entry, entry], lambda: sent.append(True))
        with self.assertRaises(ValueError):
            self.registry.launch_sent([entry, entry])
        self.assertEqual(([], [], [], True), (sent, self.lines("launch"), self.lines("free"), self.registry.whole()))


class SeamAliases(unittest.TestCase):
    """Fix round 2, Low: the seam scan resolves every call form of a launch function or the slot launch, not only its own name."""

    def test_each_call_form_of_a_launch_with_unpacked_options_is_flagged(self) -> None:
        found = {
            "a direct call": "launch_up(registry, read, project, services, send, **options)\n",
            "an import alias": "from tests.fast.admitted_launch import launch_up as start\nstart(registry, read, project, services, send, **options)\n",
            "a module alias": "import tests.fast.admitted_launch as al\nal.launch_up(registry, read, project, services, send, **options)\n",
            "a name bound to the function": "start = admitted_launch.launch_up\nstart(registry, read, project, services, send, **options)\n",
            "a name bound to a partial": "start = functools.partial(launch_one_off, registry)\nstart(read, target, one_off, send, **options)\n",
            "a chain of names": "first = launch_in_slot\nsecond = first\nsecond(run, command, 9, **options)\n",
            "a slot launch by import alias": "from tests.e2e.spark_launch import launch_in_slot as slot\nslot(run, command, 9, **options)\n",
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertEqual([source.count("\n")], launch_scan.seam_overrides(source))
        passed = {
            "another function with unpacked options": "from tests.fast.run_minimal import check as start\nstart(*words, **flags)\n",
            "a name bound to another function": "start = record.check\nstart(**flags)\n",
        }
        for case, source in passed.items():
            with self.subTest(case=case):
                self.assertEqual([], launch_scan.seam_overrides(source))

    def test_an_annotated_name_and_a_partial_under_an_alias_are_flagged(self) -> None:
        """Round 2 recheck, Low: a name bound by an annotated assignment, and a ``partial`` imported under another name."""
        found = {
            "an annotated name": (
                "from collections.abc import Callable\nfrom tests.fast.admitted_launch import launch_up\nstart: Callable = launch_up\n"
                "start(registry, read, project, services, send, **options)\n"
            ),
            "a partial under an alias": (
                "from functools import partial as bind\nfrom tests.fast.admitted_launch import launch_up\nstart = bind(launch_up, registry)\n"
                "start(read, project, services, send, **options)\n"
            ),
            "a partial under an alias with options": "from functools import partial as bind\nbind(launch_up, registry, **options)\n",
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertEqual([source.count("\n")], launch_scan.seam_overrides(source))

    def test_a_name_is_resolved_in_its_own_function_scope(self) -> None:
        """Round 2 recheck, Low: a launch alias of one function says nothing of the same name in another; a name of the module or of an enclosing
        function holds inside, unless a parameter or a local binding hides it."""
        found = {
            "a module name inside a function": "start = launch_up\ndef go():\n    return start(registry, read, project, services, send, **options)\n",
            "a function name in a nested function": (
                "def outer():\n    start = launch_up\n    def inner():\n        return start(registry, read, project, services, send, **options)\n"
                "    return inner\n"
            ),
        }
        for case, source in found.items():
            with self.subTest(case=case):
                self.assertEqual([4 if case.startswith("a function") else 3], launch_scan.seam_overrides(source))
        passed = {
            "another function's alias": (
                "from tests.fast.admitted_launch import launch_up\ndef start_service():\n    start = launch_up\n"
                "    return start(registry, read, project, services, send)\ndef record_result(record):\n    start = record.check\n"
                "    return start(**flags)\n"
            ),
            "a function's alias at the module level": (
                "def start_service():\n    start = launch_up\n    return start(registry, read, project, services, send)\nstart(**flags)\n"
            ),
            "a parameter hides a module name": "start = launch_up\ndef go(start):\n    return start(**flags)\n",
            "a local binding hides a module name": "start = launch_up\ndef go(record):\n    start = record.check\n    return start(**flags)\n",
        }
        for case, source in passed.items():
            with self.subTest(case=case):
                self.assertEqual([], launch_scan.seam_overrides(source))


if __name__ == "__main__":
    unittest.main()
