"""Rule M4.3 (lead, Dec 8 2026): no runner passes free-form Compose or Docker arguments to a launch. The shared helper builds each one-off from typed values,
admits it from Compose's own resolved model of the files that it passes, and sends exactly that command (rule M4.4 adds its closed environment and the exact
guard: ``tests/fast/test_exact_launch.py``).

Each case is offline: Docker is a stand-in engine with a stand-in Compose, and a job's process is a stub program. One class (``RealCompose``) lets the real
command-line tool print the model and the service list of a synthetic file, with no daemon, so that the stand-in's replies keep the tool's form. Every value
is synthetic. The expected words and hashes are written here by hand from Compose v5.8.0's own source (``internal/confighash/hash.go``,
``pkg/compose/reconcile.go``), not read from the code under test.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import stat
import tempfile
import threading
import unittest
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import process
from scripts.process import TimeoutExpired
from scripts.stack import spark_slot
from tests.fast import admitted_launch, compose_model, run_registry, run_save
from tests.fast.gate_stand_in import through_the_gate
from tests.fast.read_audit import run_tool
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_built_images import Survivors, survivor
from tests.fast.tool_answers import TOOL_SECONDS, scratch_environment

RUN = "a1b2c3"
OWNER = "0123456789abcdef0123456789abcdef"
SERVICE = "spark_synthetic"
LABEL = run_registry.COMPOSE_LABEL
HASH_LABEL = "com.docker.compose.config-hash"
SERVICE_LABEL = "com.docker.compose.service"


def declared_services(folder: Path, *services: str) -> tuple[Path, ...]:
    """A Compose file in ``folder`` that declares ``services``, each with nothing of its own, for a registration by a list of synthetic services."""
    path = folder / "declared.yml"
    path.write_text(json.dumps({"services": {service: {} for service in services}}))
    return (path,)


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


class World(Engine):
    """The engine and its Compose: ``config`` answers the resolved model, ``ps`` the services of the project's containers, and an inspect the labels."""

    def __init__(self, project: str, model: dict[str, Any]) -> None:
        super().__init__()
        self.project, self.model = project, model
        self.all_services = [SERVICE]
        self.container_services: list[str] = []
        self.labels: dict[tuple[str, str], dict[str, str]] = {}
        self.config_reply: tuple[int, str, str] | None = None

    def hold(self, kind: str, name: str, labels: dict[str, str] | None = None) -> None:
        self.held[(kind, name)] = {}
        self.labels[(kind, name)] = labels if labels is not None else {LABEL: self.project}

    def answer(self, words: list[str]) -> tuple[int, str, str]:
        if words[0] == "compose":
            self.commands.append(list(words))
            if "config" in words and "--services" in words:
                return 0, "".join(f"{name}\n" for name in self.all_services), ""
            if "config" in words:
                # As the real command writes it: no line break after the document (Compose v5.8.1 on Linux and macOS, read Dec 24 2026).
                return self.config_reply or (0, json.dumps(self.model, indent=2), "")
            raise AssertionError("unexpected compose command")
        if words[0] == "ps" and f'{{{{.Label "{SERVICE_LABEL}"}}}}' in words:
            self.commands.append(list(words))
            return 0, "".join(f"{name}\n" for name in self.container_services), ""
        if words[1:2] == ["inspect"] and (words[0], words[-1]) in self.labels:
            self.commands.append(list(words))
            return 0, json.dumps(self.labels[(words[0], words[-1])]) + "\n", ""
        if words[1:2] == ["inspect"] and (words[0], words[-1]) in self.held:
            self.commands.append(list(words))
            return 0, json.dumps(self.held[(words[0], words[-1])]) + "\n", ""
        return (*self(words), "")


def model_of(project: str, *, networks: dict[str, Any] | None = None, volumes: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "name": project,
        "services": {SERVICE: {"image": "synthetic:local"}},
        "networks": networks if networks is not None else {"default": {"name": f"{project}_default", "ipam": {}}},
        "volumes": volumes if volumes is not None else {"scratch": {"name": f"{project}_scratch"}},
    }


class Case(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="m4_typed_")))
        self.registry = run_registry.Registry(self.root, RUN)
        self.sent: list[Any] = []
        self.reads: list[list[str]] = []
        self.executed: list[compose_model.Built] = []
        self.docker = self.root / "docker"
        self.ran = self.root / "ran"
        self.docker.write_text(f'#!/bin/sh\necho "$@" >> {self.ran}\nexit 0\n')
        self.docker.chmod(self.docker.stat().st_mode | stat.S_IXUSR)
        # The run's context, which every target of the case takes: a launch is admitted only for the daemon of the run record.
        self.context = compose_model.RunContext(path=f"{self.root}:/usr/bin:/bin", home=str(self.root), docker=(("DOCKER_HOST", "unix:///synthetic/run.sock"),))
        self.enterContext(mock.patch.object(run_registry, "CONTEXT", self.context))

    def execute(self, world: World | None = None) -> Callable[..., tuple[int, str, str]]:
        """The stand-in for the helper's own Compose reads: it records the built command that it is given and answers like Compose."""

        def execute(built: compose_model.Built, timeout: float = 60.0) -> tuple[int, str, str]:
            self.executed.append(built)
            return (world or getattr(self, "world")).answer(list(built.words[1:]))  # noqa: B009

        return execute

    def reader(self, world: World) -> Callable[[list[str]], tuple[int, str, str]]:
        def read(words: list[str]) -> tuple[int, str, str]:
            self.reads.append(list(words))
            return world.answer(words)

        return read

    def target(self, project: str, **changes: Any) -> compose_model.ComposeTarget:
        return replace(
            compose_model.ComposeTarget(
                project, "/synthetic/compose", env_files=("host.env", "limits.env"), profiles=("batch_synthetic",), context=self.context
            ),
            **changes,
        )

    def job(self, **changes: Any) -> compose_model.OneOff:
        return replace(compose_model.OneOff(SERVICE, OWNER, entrypoint="python", arguments=("-m", "synthetic.job")), **changes)


class Building(Case):
    PROJECT = "synthetic_deployed"

    def test_the_command_is_built_from_typed_values_in_one_fixed_order(self) -> None:
        mount = compose_model.Mount("volume", f"{self.PROJECT}_scratch", "/scratch", read_only=True)
        command = compose_model.one_off_words(self.target(self.PROJECT), self.job(environment=(("B", "2"), ("A", "1")), pull_never=True, mounts=(mount,)))
        self.assertEqual(
            (
                "docker", "compose", "--project-directory", "/synthetic/compose", "--file", "/synthetic/compose/compose.yml",
                "--env-file", "/synthetic/compose/host.env", "--env-file", "/synthetic/compose/limits.env", "--profile", "batch_synthetic",
                "--project-name", self.PROJECT, "run", "--no-TTY", "--no-deps", "--pull", "never", "--env", "A=1", "--env", "B=2",
                "--entrypoint", "python", "--name", spark_slot.SLOT_NAME, "--label", f"{spark_slot.OWNER_LABEL}={OWNER}",
                "--volume", f"{self.PROJECT}_scratch:/scratch:ro", SERVICE, "-m", "synthetic.job",
            ),
            command.words,
        )  # fmt: skip

    def test_a_value_that_would_be_a_compose_option_or_another_source_is_no_typed_value(self) -> None:
        bad: dict[str, Callable[[], object]] = {
            "a service that is an option": lambda: compose_model.OneOff("--remove-orphans", OWNER),
            "a service with a path": lambda: compose_model.OneOff("../other", OWNER),
            "an owner that is no random text": lambda: compose_model.OneOff(SERVICE, "x y"),
            "an entrypoint that is an option": lambda: self.job(entrypoint="--env-file"),
            "an environment name with an equals sign": lambda: self.job(environment=(("A=b", "c"),)),
            "an environment name that is an option": lambda: self.job(environment=(("--x", "c"),)),
            "an environment value with a null": lambda: self.job(environment=(("A", "b\0"),)),
            "a mount target that is relative": lambda: compose_model.Mount("volume", "x", "relative"),
            "a mount kind of another form": lambda: compose_model.Mount("tmpfs", "x", "/x"),
            "a bind source that is relative": lambda: compose_model.Mount("bind", "relative", "/x"),
            "a volume source that is a path": lambda: compose_model.Mount("volume", "/path", "/x"),
            "a project that is an option": lambda: self.target("-p"),
            "a Compose file in another folder": lambda: self.target(self.PROJECT, files=("../other.yml",)),
            "an environment file that is an option": lambda: self.target(self.PROJECT, env_files=("--remove-orphans",)),
            "a folder that is relative": lambda: self.target(self.PROJECT, directory="relative"),
            "a profile that is an option": lambda: self.target(self.PROJECT, profiles=("--all-resources",)),
        }
        for case, make in bad.items():
            with self.subTest(case=case), self.assertRaises(ValueError):
                make()

    def test_the_model_read_and_the_send_pass_the_same_files_and_settings(self) -> None:
        target = self.target(self.PROJECT)
        model = compose_model.model_words(target, SERVICE)
        run = compose_model.one_off_words(target, self.job())
        head = compose_model.compose_words(target)
        self.assertEqual(
            (("docker", *head), ("config", "--format", "json", "--no-env-resolution", SERVICE)), (model.words[: len(head) + 1], model.words[len(head) + 1 :])
        )
        self.assertEqual(("docker", *head), run.words[: len(head) + 1])
        self.assertIn("--env-file", head)


class Deployed(Case):
    PROJECT = "synthetic_deployed"

    def setUp(self) -> None:
        super().setUp()
        self.world = World(self.PROJECT, model_of(self.PROJECT))
        for kind, name in (("network", f"{self.PROJECT}_default"), ("volume", f"{self.PROJECT}_scratch")):
            self.world.hold(kind, name)

    def one_off(self, *, world: World | None = None, send: Callable[[Any], Any] | None = None, one_off: compose_model.OneOff | None = None) -> Any:
        return admitted_launch.launch_deployed_one_off(
            self.registry,
            self.reader(world or self.world),
            self.target(self.PROJECT),
            one_off or self.job(),
            send or self.sent.append,
            execute=self.execute(world or self.world),
        )

    def test_a_launch_whose_model_resources_are_all_there_sends_exactly_the_built_command(self) -> None:
        self.one_off()
        self.assertEqual([compose_model.one_off_words(self.target(self.PROJECT), self.job())], self.sent)
        self.assertEqual([], self.registry.entries())
        self.assertTrue(run_registry.Cleaner(self.registry, self.world).read_back())

    def test_a_resource_of_the_model_that_is_missing_sends_nothing(self) -> None:
        for kind, name in (("network", f"{self.PROJECT}_default"), ("volume", f"{self.PROJECT}_scratch")):
            with self.subTest(missing=name):
                labels = self.world.labels.pop((kind, name))
                held = self.world.held.pop((kind, name), None)
                with self.assertRaises(admitted_launch.ResourceMissing):
                    self.one_off()
                self.world.labels[(kind, name)] = labels
                if held is not None:
                    self.world.held[(kind, name)] = held
        self.assertEqual([], self.sent)

    def test_a_volume_that_only_an_inactive_service_uses_is_not_asked_for(self) -> None:
        """Compose 5.8.0 drops each network and volume that the requested service and its dependencies do not use: the model has none (round 5, M5)."""
        self.world.all_services = [SERVICE, "spark_other"]
        self.assertNotIn(("volume", f"{self.PROJECT}_other_scratch"), self.world.held)
        self.one_off()
        self.assertEqual(1, len(self.sent))
        self.assertFalse(any("other_scratch" in " ".join(words) for words in self.reads))

    def test_a_resource_that_the_model_names_is_read_by_the_name_that_compose_resolved(self) -> None:
        self.world.model = model_of(
            self.PROJECT, volumes={"scratch": {"name": "synthetic_fixed_name"}, "outside": {"name": "synthetic_outside", "external": True}}
        )
        self.world.hold("volume", "synthetic_fixed_name")
        self.one_off()
        inspected = [words[-1] for words in self.reads if words[1:2] == ["inspect"]]
        self.assertIn("synthetic_fixed_name", inspected)
        self.assertNotIn("synthetic_outside", inspected)
        self.assertEqual(1, len(self.sent))

    def test_a_present_resource_whose_configuration_hash_differs_is_refused_because_compose_would_recreate_it(self) -> None:
        # json.Marshal of compose-go's NetworkConfig and VolumeConfig, in their field order, as internal/confighash/hash.go hashes them.
        network = digest('{"name":"synthetic_deployed_default","ipam":{}}')
        volume = digest('{"name":"synthetic_deployed_scratch","driver":"local"}')
        for kind, name, good in (("network", f"{self.PROJECT}_default", network), ("volume", f"{self.PROJECT}_scratch", volume)):
            for case, labels, refused in (
                ("a stale hash", {LABEL: self.PROJECT, HASH_LABEL: "synthetic-stale"}, True),
                ("the current hash", {LABEL: self.PROJECT, HASH_LABEL: good}, False),
                ("no hash, which Compose leaves as it is", {LABEL: self.PROJECT}, False),
            ):
                self.world.labels[(kind, name)] = labels
                with self.subTest(kind=kind, case=case):
                    self.sent.clear()
                    if refused:
                        with self.assertRaises(admitted_launch.ResourceMissing):
                            self.one_off()
                        self.assertEqual([], self.sent)
                    else:
                        self.one_off()
                        self.assertEqual(1, len(self.sent))
            self.world.labels[(kind, name)] = {LABEL: self.PROJECT}

    def test_the_hash_follows_the_declared_configuration(self) -> None:
        declared = {
            "default": {
                "name": f"{self.PROJECT}_default",
                "driver": "bridge",
                "driver_opts": {"b": "2", "a": "1"},
                "ipam": {"config": [{"subnet": "10.1.0.0/16"}]},
                "internal": True,
            }
        }  # fmt: skip
        self.world.model = model_of(self.PROJECT, networks=declared)
        current = digest(
            '{"name":"synthetic_deployed_default","driver":"bridge","driver_opts":{"a":"1","b":"2"},"ipam":{"config":[{"subnet":"10.1.0.0/16"}]},"internal":true}'
        )
        self.world.labels[("network", f"{self.PROJECT}_default")] = {LABEL: self.PROJECT, HASH_LABEL: current}
        self.one_off()
        self.assertEqual(1, len(self.sent))

    def test_an_orphan_that_compose_would_remove_refuses_the_launch(self) -> None:
        self.world.container_services = [SERVICE, "synthetic_old_service"]
        with self.assertRaises(admitted_launch.NameTaken):
            self.one_off()
        self.assertEqual([], self.sent)
        self.world.container_services = [SERVICE]
        self.one_off()
        self.assertEqual(1, len(self.sent))
        self.assertTrue(any("--services" in built.words and "*" in built.words for built in self.executed))

    def test_a_read_that_cannot_run_or_ends_after_a_warning_admits_nothing(self) -> None:
        def silent(words: list[str]) -> tuple[int, str, str]:
            raise TimeoutExpired(["docker"], 1)

        read = self.reader(self.world)

        def warned(words: list[str]) -> tuple[int, str, str]:
            code, out, _ = read(words)
            return code, out, "synthetic warning\n" if words[1:2] == ["ls"] else ""

        for case, reader in {"silent": silent, "warned": warned}.items():
            with self.subTest(case=case), self.assertRaises(admitted_launch.NameTaken):
                admitted_launch.launch_deployed_one_off(
                    self.registry,
                    reader,
                    self.target(self.PROJECT),
                    self.job(),
                    self.sent.append,
                    execute=lambda built, timeout=60.0, reader=reader: reader(list(built.words[1:])),
                )
        self.assertEqual([], self.sent)

    def test_the_reads_are_part_of_the_launch_that_settlement_waits_for(self) -> None:
        seen: list[bool] = []
        read = self.reader(self.world)

        def watched(words: list[str]) -> tuple[int, str, str]:
            seen.append(admitted_launch.settled(0))
            return read(words)

        admitted_launch.launch_deployed_one_off(
            self.registry,
            watched,
            self.target(self.PROJECT),
            self.job(),
            self.sent.append,
            execute=lambda built, timeout=60.0: watched(list(built.words[1:])),
        )
        self.assertEqual(({False}, 1), (set(seen), len(self.sent)))
        self.assertTrue(admitted_launch.settled(0))

    def test_a_read_of_the_admission_whose_process_may_still_run_leaves_a_pending_launch(self) -> None:
        """Finding 3 of round 4: the read of Compose's model is a Docker process of the run. One that outlives its kill sends nothing, and it leaves a launch of
        the ledger with no outcome line, so the cleanup is inconclusive while it may still run."""
        survivors = Survivors(self)
        read = self.reader(self.world)

        def execute(built: compose_model.Built, timeout: float = 60.0) -> tuple[int, str, str]:
            with survivors.outliving(survivor):
                words = ["--host", self.registry.require_record(), "image", "inspect", "left-running"]
                through_the_gate(process.run_command)(str(survivors.docker), words, timeout=0.2)
            return read(list(built.words[1:]))

        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch_deployed_one_off(self.registry, read, self.target(self.PROJECT), self.job(), self.sent.append, execute=execute)
        self.assertEqual([], self.sent)
        self.assertNotEqual([], self.registry.unsettled_launches())
        self.assertFalse(run_registry.Cleaner(self.registry, self.world).read_back())

    def test_a_model_that_is_not_whole_admits_nothing(self) -> None:
        replies = {
            "cut": (0, '{"name": "synthetic_deployed"', ""),
            "not a number": (0, '{"name": "synthetic_deployed", "services": {"spark_synthetic": {}}, "x": NaN}\n', ""),
            "a key twice": (0, '{"name": "a", "name": "synthetic_deployed", "services": {"spark_synthetic": {}}}\n', ""),
            "a diagnostic beside it": (0, json.dumps(model_of(self.PROJECT)) + "\n", "synthetic warning\n"),
            "an exit status": (1, json.dumps(model_of(self.PROJECT)) + "\n", ""),
            "an array": (0, "[]\n", ""),
        }
        for case, reply in replies.items():
            self.world.config_reply = reply
            with self.subTest(case=case), self.assertRaises(admitted_launch.NameTaken):
                self.one_off()
        self.world.config_reply = None
        for case, model in {"another project": model_of("synthetic_other"), "another service": {**model_of(self.PROJECT), "services": {"x": {}}}}.items():
            self.world.model = model
            with self.subTest(case=case), self.assertRaises(admitted_launch.NameTaken):
                self.one_off()
        self.assertEqual([], self.sent)

    def test_a_reply_of_an_inspect_that_is_not_whole_is_no_proof_that_a_resource_is_there(self) -> None:
        replies = {
            "cut": "{",
            "not a number": '{"synthetic":NaN}\n',
            "a label twice": '{"synthetic":"one","synthetic":"two"}\n',
            "a label that is no text": '{"synthetic":{}}\n',
            "an array": "[]\n",
            "no line break": "{}",
        }
        for case, reply in replies.items():
            read = self.reader(self.world)

            def inspected(words: list[str], reply: str = reply, read: Any = read) -> tuple[int, str, str]:
                return (0, reply, "") if words[1:2] == ["inspect"] and words[-1].endswith("_scratch") else read(words)

            with self.subTest(case=case), self.assertRaises(admitted_launch.ResourceMissing):
                admitted_launch.launch_deployed_one_off(
                    self.registry, inspected, self.target(self.PROJECT), self.job(), self.sent.append, execute=self.execute(self.world)
                )
        self.world.labels[("volume", f"{self.PROJECT}_scratch")] = {}
        self.assertEqual([], self.sent)

    def test_a_deployed_launch_takes_no_mount_of_the_run_s_volumes_and_a_bind_only_from_a_folder_that_the_run_made(self) -> None:
        with self.assertRaises(ValueError):
            self.one_off(one_off=self.job(mounts=(compose_model.Mount("volume", "probe_scratch", "/probe"),)))
        source = self.root / "absent"
        with self.assertRaises(ValueError):
            self.one_off(one_off=self.job(mounts=(compose_model.Mount("bind", str(source), "/probe"),)))
        folder = run_registry.scratch_folder(self.registry, "synthetic", within=self.root)
        self.one_off(one_off=self.job(mounts=(compose_model.Mount("bind", str(folder), "/probe"),)))
        self.assertEqual(1, len(self.sent))

    def test_nothing_is_sent_once_the_registry_is_sealed_also_when_the_seal_came_during_the_reads(self) -> None:
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            self.one_off()
        self.registry = run_registry.Registry(Path(tempfile.mkdtemp(dir=self.root)), RUN)
        read = self.reader(self.world)

        def sealing(words: list[str]) -> tuple[int, str, str]:
            self.registry.seal()
            return read(words)

        with self.assertRaises(run_registry.RegistrySealed):
            admitted_launch.launch_deployed_one_off(
                self.registry,
                sealing,
                self.target(self.PROJECT),
                self.job(),
                self.sent.append,
                execute=lambda built, timeout=60.0: sealing(list(built.words[1:])),
            )
        self.assertEqual([], self.sent)
        self.assertTrue(admitted_launch.settled(0))


class Own(Case):
    """A one-off of the run's own project: every network and volume that the model makes is a name that the run registered and read free."""

    def setUp(self) -> None:
        super().setUp()
        self.project = run_registry.launch_name(self.registry, "synthetic-owned")
        self.registered = run_registry.register_compose(self.registry, self.project, (), ["scratch"])
        self.world = World(self.project, model_of(self.project))

    def one_off(self, one_off: compose_model.OneOff | None = None, send: Callable[[Any], Any] | None = None, world: World | None = None) -> Any:
        return admitted_launch.launch_one_off(
            self.registry,
            self.reader(world or self.world),
            self.target(self.project),
            one_off or self.job(),
            send or self.sent.append,
            execute=self.execute(world or self.world),
        )

    def test_a_launch_marks_the_registered_network_and_volume_and_sends_the_built_command(self) -> None:
        self.one_off()
        self.assertEqual([compose_model.one_off_words(self.target(self.project), self.job())], self.sent)
        self.assertTrue(all(self.registry.cleared(entry) for entry in self.registered))

    def test_a_network_or_volume_that_the_model_makes_and_the_run_did_not_register_is_refused_before_dispatch(self) -> None:
        for case, model in {
            "a volume": model_of(self.project, volumes={"scratch": {"name": f"{self.project}_scratch"}, "extra": {"name": f"{self.project}_extra"}}),
            "a network": model_of(self.project, networks={"default": {"name": f"{self.project}_default"}, "side": {"name": f"{self.project}_side"}}),
            "a volume under another name": model_of(self.project, volumes={"scratch": {"name": "synthetic_elsewhere"}}),
        }.items():
            self.world.model = model
            with self.subTest(case=case), self.assertRaises(admitted_launch.NameTaken):
                self.one_off()
        self.assertEqual([], self.sent)
        self.assertEqual([], [entry for entry in self.registered if self.registry.cleared(entry)])

    def test_a_mount_is_a_registered_volume_or_a_folder_that_the_run_made_and_that_is_there(self) -> None:
        volume = f"{self.project}_scratch"
        with self.assertRaises(ValueError):
            self.one_off(self.job(mounts=(compose_model.Mount("volume", "probe_scratch", "/probe"),)))
        with self.assertRaises(ValueError):
            self.one_off(self.job(mounts=(compose_model.Mount("bind", str(self.root / "absent"), "/probe"),)))
        self.assertEqual([], self.sent)
        folder = run_registry.scratch_folder(self.registry, "synthetic", within=self.root)
        self.one_off(self.job(mounts=(compose_model.Mount("volume", volume, "/scratch"), compose_model.Mount("bind", str(folder), "/probe"))))
        self.assertEqual(1, len(self.sent))
        folder.rmdir()
        with self.assertRaises(ValueError):
            self.one_off(self.job(mounts=(compose_model.Mount("bind", str(folder), "/probe"),)))

    def test_a_present_registered_network_with_a_stale_hash_is_refused_after_an_earlier_launch(self) -> None:
        self.one_off()
        self.world.hold("network", f"{self.project}_default", {LABEL: self.project, HASH_LABEL: "synthetic-stale"})
        with self.assertRaises(admitted_launch.ResourceMissing):
            self.one_off()
        self.assertEqual(1, len(self.sent))

    def test_a_name_that_is_taken_sends_nothing_and_the_project_stays_refused(self) -> None:
        self.world.hold("volume", f"{self.project}_scratch", {"owner": "someone-else"})
        with self.assertRaises(admitted_launch.NameTaken):
            self.one_off()
        self.world.held.clear()
        self.world.labels.clear()
        with self.assertRaises(admitted_launch.NameTaken):
            self.one_off()
        self.assertEqual([], self.sent)

    def test_a_project_that_the_run_never_registered_is_no_launch(self) -> None:
        with self.assertRaises(ValueError):
            admitted_launch.launch_one_off(
                self.registry,
                self.reader(World("synthetic-unregistered", model_of("synthetic-unregistered"))),
                self.target("synthetic-unregistered"),
                self.job(),
                self.sent.append,
                execute=self.execute(World("synthetic-unregistered", model_of("synthetic-unregistered"))),
            )
        self.assertEqual([], self.sent)


class Up(Case):
    """The ``up`` of the run's own project in the typed form: the model that Compose resolves for the services holds each service that they wait for, and every
    container, network and volume of it is a registered name (the list of registered resources is no longer assumed to be what the up makes)."""

    def setUp(self) -> None:
        super().setUp()
        self.project = run_registry.launch_name(self.registry, "synthetic-up")
        self.world = World(self.project, model_of(self.project))
        self.world.model["services"] = {"main": {}, "dep": {}}
        self.world.all_services = ["main", "dep"]

    def up(self, services: tuple[str, ...] = ("main",)) -> Any:
        return admitted_launch.launch_up(
            self.registry, self.reader(self.world), self.project, services, self.sent.append, target=self.target(self.project), execute=self.execute(self.world)
        )

    def test_a_service_that_the_started_service_waits_for_is_registered_or_nothing_is_sent(self) -> None:
        run_registry.register_compose(self.registry, self.project, ("main",), ["scratch"], files=declared_services(self.root, "main"))
        with self.assertRaises(ValueError):
            self.up()
        self.assertEqual([], self.sent)

    def test_an_up_of_a_service_that_waits_for_another_is_sent_when_the_project_is_registered_from_its_files(self) -> None:
        (self.root / "compose.yml").write_text(
            "services:\n  main:\n    depends_on: [dep]\n    volumes: [scratch:/scratch]\n  dep:\n    image: synthetic\nvolumes:\n  scratch:\n"
        )
        entries = run_registry.register_project(self.registry, self.root, self.project, ("main",))
        self.up()
        self.assertEqual([compose_model.up_words(self.target(self.project), ("main",))], self.sent)
        containers = [entry for entry in entries if entry.kind == "container"]
        self.assertEqual({f"{self.project}-main-1", f"{self.project}-dep-1"}, {entry.name for entry in containers})
        self.assertTrue(all(self.registry.cleared(entry) for entry in containers))

    def test_a_network_or_volume_that_the_model_makes_and_the_run_did_not_register_is_refused(self) -> None:
        run_registry.register_compose(self.registry, self.project, ("main", "dep"), [], files=declared_services(self.root, "main", "dep"))
        with self.assertRaises(admitted_launch.NameTaken):
            self.up()
        self.assertEqual([], self.sent)

    def test_an_up_whose_services_resources_and_containers_are_all_registered_is_sent_and_an_orphan_refuses_it(self) -> None:
        entries = run_registry.register_compose(self.registry, self.project, ("main", "dep"), ["scratch"], files=declared_services(self.root, "main", "dep"))
        self.world.container_services = ["main", "old_service"]
        with self.assertRaises(admitted_launch.NameTaken):
            self.up()
        self.world.container_services = []
        self.up()
        self.assertEqual([compose_model.up_words(self.target(self.project), ("main",))], self.sent)
        self.assertTrue(all(self.registry.cleared(entry) for entry in entries))


class SlotRead(Case):
    """A launch that follows the seal: the worker paused in the Spark slot read after the resource checks, the seal came, and the job started anyway."""

    def test_the_job_does_not_start_when_the_seal_came_while_the_slot_read_was_in_flight(self) -> None:
        project = run_registry.launch_name(self.registry, "synthetic-owned")
        run_registry.register_compose(self.registry, project, (), ["scratch"])
        world = World(project, model_of(project))
        first_read, resume = threading.Event(), threading.Event()
        outcomes: list[object] = []
        spark = import_runner("spark_launch")

        def slot_aware(command: list[str], timeout: float) -> tuple[int, str, str]:
            if command[1:3] == ["container", "ls"]:
                first_read.set()
                if not resume.wait(10):
                    raise AssertionError("the stand-in slot read did not resume")
                return 0, "", ""
            raise AssertionError("only the slot read goes through the runner's own command")

        def send(command: compose_model.Built) -> Any:
            return spark.launch_in_slot(slot_aware, command, 30)

        def worker() -> None:
            try:
                with run_save.stop_rule():
                    outcomes.append(
                        admitted_launch.launch_one_off(self.registry, self.reader(world), self.target(project), self.job(), send, execute=self.execute(world))
                    )
            except BaseException as error:
                outcomes.append(error)

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            self.assertTrue(first_read.wait(10))
            self.assertFalse(admitted_launch.settled(0))
            self.registry.seal()
        finally:
            resume.set()
            thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertFalse(self.ran.exists())
        self.assertEqual([run_registry.RegistrySealed], [type(item) for item in outcomes])
        self.assertTrue(admitted_launch.settled(0))


class RealCompose(unittest.TestCase):
    """The two reads of the admission that ask no daemon, as the real Compose answers them: a stand-in that ended the model with a line break hid that every
    typed launch was refused on a real host (Dec 24 2026)."""

    PROJECT = "synthetic_real"

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="typed_compose_"))).resolve()
        other = {"image": "synthetic:1", "networks": ["inner"], "volumes": ["held:/held"]}
        service = {"image": "synthetic:1", "depends_on": ["other"]}
        document = {"services": {SERVICE: service, "other": other}, "networks": {"inner": {}}, "volumes": {"held": {}, "unused": {}}}
        (self.folder / "compose.yml").write_text(json.dumps(document))
        self.target = compose_model.ComposeTarget(self.PROJECT, str(self.folder))

    def answer(self, built: compose_model.Built) -> tuple[int, str, str]:
        docker = shutil.which("docker")
        if docker is None:
            raise RuntimeError("the Docker command-line tool is not installed")
        environment = scratch_environment(self.folder) | {"DOCKER_CONFIG": str(self.folder), "DOCKER_HOST": f"unix://{self.folder}/no_daemon.sock"}
        result = run_tool(docker, built.words[1:], cwd=self.folder, env=environment, timeout=TOOL_SECONDS, places=(self.folder,))
        return result.returncode, result.stdout, result.stderr

    def test_the_model_that_compose_prints_is_read_as_one_whole_reply(self) -> None:
        code, out, err = self.answer(compose_model.model_words(self.target, SERVICE))
        self.assertEqual((0, ""), (code, err))
        model = compose_model.parse_model(out, project=self.PROJECT, services=(SERVICE,), target=self.target)
        self.assertEqual({SERVICE, "other"}, set(model.services))
        named = {(resource.kind, resource.name) for resource in model.managed()}
        self.assertEqual({("network", f"{self.PROJECT}_default"), ("network", f"{self.PROJECT}_inner"), ("volume", f"{self.PROJECT}_held")}, named)
        self.assertIsNone(model.inputs)

    def test_the_service_list_that_compose_prints_is_read_as_a_whole_listing(self) -> None:
        listed = admitted_launch.lines_of(*self.answer(compose_model.services_words(self.target)))
        self.assertEqual({SERVICE, "other"}, set(listed))


if __name__ == "__main__":
    unittest.main()
