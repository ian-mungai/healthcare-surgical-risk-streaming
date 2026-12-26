"""The streaming and replay runners of the minimal form, run through ``main`` with Docker stood in: each resource is in the run registry before the command
that makes it, the teardown goes through the shared cleaner and the read-back by run label is the record's cleanup answer, and nothing that a command printed
is saved. The runners are Git-ignored, so each case skips a runner that is not here. No Docker, Kafka, registry, Nessie, host or network is used."""

from __future__ import annotations

import contextlib
import io
import ipaddress
import json
import re
import tempfile
import unittest
from collections.abc import Iterable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.formats import FORMATS, schema_of
from replay.service.registry import RegistryError, RegistryRefused
from scripts import results
from scripts.process import CompletedProcess
from scripts.stack.nessie import NessieError
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import docker_gate, run_data, run_minimal, run_registry
from tests.fast.docker_host_stand_in import without_daemon
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import Catalog, Engine, inspect_reply, one_short_write

SKIPPED = "the runners are Git-ignored and not in this checkout"
# A text that stands for a value that a command printed, built while the test runs so that no constant of a source holds it.
PRINTED = "".join(("763846", "271"))
EVERY_CASE = frozenset(range(1, 6389))
RUN_FILES = {"record.json", "retention.json", "log.txt", "registry.jsonl", "journal.jsonl"}
# The topics of the deploy's list, which the deployed broker always holds.
DEPLOYED_TOPICS = {"replay_events", "feature_ready", "warnings", "risk_scores"}


def present(*names: str) -> bool:
    return all((ROOT / "tests" / "e2e" / f"{name}.py").is_file() for name in names)


def project_of(registry: run_registry.Registry, stem: str) -> str:
    """The one launch-unique project of the run (design M4): ``stem``, the run's token and eight hex digits, read from the volumes that the run registered."""
    projects = {entry.name.split("_", 1)[0] for entry in registry.entries("volume") if entry.name.startswith(f"{stem}-")}
    if len(projects) != 1 or not re.fullmatch(rf"{re.escape(stem)}-{registry.run}-[0-9a-f]{{8}}", project := projects.pop()):
        raise AssertionError(f"not one launch-unique project of the run: {sorted(projects)}")
    return project


def after(words: list[str], flag: str) -> str:
    return words[words.index(flag) + 1]


def removes_an_image(words: list[str]) -> bool:
    """Whether a command removes or untags an image: ``docker image rm`` or ``docker rmi`` (a run removes none: owner decision B)."""
    return "rmi" in words or any(words[index : index + 2] == ["image", "rm"] for index in range(len(words)))


PROJECT_FILTER = f"label={run_registry.COMPOSE_LABEL}="


def own_listing(rest: list[str]) -> bool:
    """Whether the Docker words ``rest`` are the Docker step gate's listing of a project's containers or networks by the project's label."""
    return rest[:2] in (["ps", "--all"], ["network", "ls"]) and "--no-trunc" in rest and after(rest, "--filter").startswith(PROJECT_FILTER)


class Commands:
    """The commands that a runner sends. It notes each name of a create command that was not in the run registry by then, and answers ``fail`` with exit 1.
    Every command prints the marker, so that a saved file that holds it holds output of a command."""

    def __init__(self, root: Path, fail: str) -> None:
        self.root = root
        self.fail = fail
        self.sent: list[list[str]] = []
        self.unregistered: list[str] = []
        self.engine: list[list[str]] = []
        # The volumes and networks that a removal took (design M4: the engine holds a project's volume or network only after a launch of the project).
        self.gone: set[str] = set()

    def added(self) -> list[dict[str, Any]]:
        """The ``add`` lines of the registry of the run. A line that is not one whole object, which a cut write leaves, is passed over here: the engine that
        this stands in for reads no registry."""
        found: list[dict[str, Any]] = []
        for path in (self.root / "runs").glob("*/registry.jsonl"):
            for text in path.read_text().splitlines():
                try:
                    line = json.loads(text)
                except ValueError:
                    continue
                if line["event"] == "add":
                    found.append(line)
        return found

    def registered(self) -> set[str]:
        return {line["name"] for line in self.added()}

    def made_labels(self, words: list[str]) -> str | None:
        """The reply to the runner's read of the labels of a volume or a network that its commands can make, and to the gate's proof of its owner (its name and
        labels, ``run_registry.owner_words``): the engine holds it with the label that the run registered it with. ``None`` for any other command."""
        if words[-5:-3] not in (["volume", "inspect"], ["network", "inspect"]) or words[-3] != "--format":
            return None
        if words[-2] not in (run_registry.LABEL_FORMAT[words[-5]], run_registry.OWNER_FORMAT[words[-5]]):
            return None
        if not self.held(words[-1]):
            return None
        for line in self.added():
            if (line["kind"], line["name"]) == (words[-5], words[-1]):
                key, _, value = line["label"].partition("=")
                return inspect_reply(words[-5:], {key: value})
        return None

    def held(self, name: str) -> bool:
        """Whether the engine holds the registered volume or network ``name``: a Compose ``up`` or ``run`` of its project was sent (design M4: its name was
        read free before that launch) and no removal took it since."""
        projects = {after(words, "-p") for words in self.sent if "compose" in words and "-p" in words and ("up" in words or "run" in words)}
        return name not in self.gone and name in self.registered() and any(name.startswith(f"{project}_") for project in projects)

    def name_read(self, words: list[str]) -> CompletedProcess[str] | None:
        """Docker's reply to the exact-name reads of the shared rule (``run_registry.name_free``): no container of the name is there, and a volume or network
        only once a launch of its project made it (``held``), with nothing on standard error but the inspect's missing-name diagnostic; a removal of a volume
        or network takes it. ``None`` for any other command."""
        rest = words[words.index("docker") + 1 :] if "docker" in words else []
        if own_listing(rest):
            # The gate's proof of what a Compose command of the project can reach (``Gate.touched``): the engine holds no container of it, and its networks.
            project = after(rest, "--filter").removeprefix(PROJECT_FILTER)
            held = [line["name"] for line in self.added() if line["kind"] == "network" and line["name"].startswith(f"{project}_") and self.held(line["name"])]
            return CompletedProcess(words, 0, "".join(f"{name}\n" for name in held if rest[0] == "network"), "")
        if rest[:2] == ["container", "inspect"]:
            return CompletedProcess(words, 1, "", f"Error: No such container: {words[-1]}\n")
        if rest[:2] == ["ps", "--all"] and any(word.startswith("name=^/") for word in rest):
            return CompletedProcess(words, 0, "", "")
        if rest[:2] in (["volume", "inspect"], ["network", "inspect"]) and not self.held(words[-1]):
            return CompletedProcess(words, 1, "", f"Error: No such {rest[0]}: {words[-1]}\n")
        if rest[:2] in (["volume", "ls"], ["network", "ls"]) and any(word.startswith("name=") for word in rest):
            name = next(word for word in rest if word.startswith("name=")).removeprefix("name=")
            return CompletedProcess(words, 0, f"{name}\n" if self.held(name) else "", "")
        if rest[:2] in (["volume", "rm"], ["network", "rm"]):
            self.gone.add(words[-1])
            return CompletedProcess(words, 0, f"{words[-1]}\n", "")
        if rest[:2] == ["image", "inspect"] and words[-1] in self.registered() and words[-1] not in self.built():
            return CompletedProcess(words, 1, "", f"Error: No such image: {words[-1]}\n")
        if rest[:2] == ["image", "ls"] and any(word.startswith("reference=") for word in rest):
            name = next(word for word in rest if word.startswith("reference=")).removeprefix("reference=")
            if name in self.registered():
                return CompletedProcess(words, 0, f"{name}\n" if name in self.built() else "", "")
        return None

    def built(self) -> set[str]:
        """The image tags that a build of the run made: a run removes none."""
        return {after(words, "--tag") for words in self.sent if "build" in words and "--tag" in words}

    def made_by(self, words: list[str]) -> Iterable[str]:
        for flag in ("--name", "--tag"):
            if flag in words:
                yield after(words, flag)
        if "up" in words and "compose" in words:
            project = after(words, "-p") if "-p" in words else after(words, "--project-name")
            services = words[words.index("up") + 1 :]
            while services and services[0].startswith("--"):
                services = services[2:] if services[0] == "--wait-timeout" else services[1:]
            yield from (f"{project}-{service}-1" for service in services)
        if "compose" in words and "run" in words and "--name" not in words:
            yield "a one-off container with no name of the run"

    def __call__(self, program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
        launched()
        words = [program, *arguments]
        # The words after the Docker step gate's own daemon option (rule G1), also of a Docker command under ``sudo``.
        if "docker" in words and words[words.index("docker") + 1 : words.index("docker") + 2] == ["--host"]:
            del words[words.index("docker") + 1 : words.index("docker") + 3]
        self.sent.append(words)
        self.unregistered += [name for name in self.made_by(words) if name not in self.registered()]
        if (labels := self.made_labels(words)) is not None:
            return CompletedProcess(words, 0, labels, "")
        if (read := self.name_read(words)) is not None:
            return read
        code = 1 if self.fail in words else 0
        return CompletedProcess(words, code, f"{PRINTED}\n" if code else "", f"{PRINTED}\n")

    def docker(self, words: list[str]) -> tuple[int, str]:
        """The engine as the cleaner asks it: nothing of any name is there."""
        self.engine.append(words)
        return (1, "") if words[1:2] == ["inspect"] else (0, "")

    def inspected(self) -> set[str]:
        return {words[-1] for words in self.engine if words[1:2] == ["inspect"]}


class DrivenRun(unittest.TestCase):
    """The common checks of a run that ``main`` of a runner made under ``root``."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stream_group_"))).resolve()
        self.table = self.root / "clinical_data.csv"
        self.table.write_text("caseid,subjectid\n")

    def run_main(self, module: Any, arguments: list[str], stand_ins: dict[str, Any], commands: Commands, *also: Any) -> tuple[int, str]:
        """``module.main`` with each stand-in put in every module of ``module`` and ``also`` that has the name."""
        printed = io.StringIO()
        patches: list[Any] = [mock.patch.object(held, name, value) for held in (module, *also) for name, value in stand_ins.items() if name in vars(held)]
        patches += [
            mock.patch.object(run_record, "ROOT", self.root),
            mock.patch.object(run_data, "pinned_cases", lambda _: (EVERY_CASE, EVERY_CASE)),
            # The cleaner's Docker (its reads, stops and removals) is the stand-in engine: the gate's adapter of the cleaner (``Gate.apart``, round 7)
            # takes the place of the round 6 adapter (``run_registry.local_docker``) here.
            mock.patch.object(docker_gate.Gate, "apart", lambda _gate, *_a, **_k: lambda words, *_: commands.docker(words)),
        ]
        with contextlib.ExitStack() as opened, contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            for patch in patches:
                opened.enter_context(patch)
            code = module.main(arguments)
        return code, printed.getvalue()

    def folder(self) -> Path:
        (folder,) = (self.root / "runs").iterdir()
        return folder

    def record(self) -> dict[str, Any]:
        found: dict[str, Any] = json.loads((self.folder() / "record.json").read_text())
        return found

    def stream_stand_ins(self, commands: Commands) -> dict[str, Any]:
        return {
            "ROOT": self.root,
            "EVIDENCE_RUNS": self.root / "runs",
            "run_command": commands,
            "recorded_state": lambda _: ("a" * 40, "b" * 64),
            "free_memory_bytes": lambda *_: 10**12,
            "fill_landed_cache": lambda *_: {"clinical_data.csv": self.table},
            "build_landed_copy": lambda *_: (None, self.table),
            "RegistryClient": lambda *_: SimpleNamespace(set_global_rule=lambda _: None),
            "NessieClient": lambda *_: None,
        }

    def assert_nothing_printed_is_saved(self, console: str) -> None:
        self.assertNotIn(PRINTED, console)
        for path in self.folder().iterdir():
            self.assertNotIn(PRINTED, path.read_text(), path.name)


@unittest.skipUnless(present("stack_replay"), SKIPPED)
class ReplayStackRun(DrivenRun):
    def drive(self) -> tuple[int, str, Commands]:
        module = import_runner("stack_replay")
        commands = Commands(self.root, "--create")
        stand_ins = {
            "ROOT": self.root,
            "run_command": commands,
            "recorded_state": lambda _: ("a" * 40, "b" * 64),
            "require_memory": lambda *_: None,
            "fill_landed_cache": lambda *_: {"clinical_data.csv": self.table},
            "build_landed_copy": lambda *_: (None, self.table),
            "RegistryClient": lambda *_: SimpleNamespace(set_global_rule=lambda _: None),
        }
        code, console = self.run_main(module, ["--iteration"], stand_ins, commands)
        return code, console, commands

    def test_every_resource_is_registered_before_its_command_and_the_cleaner_asks_for_each_by_name(self) -> None:
        code, _, commands = self.drive()
        self.assertEqual([], commands.unregistered)
        registry = run_registry.Registry.load(self.folder() / "registry.jsonl")
        self.assertEqual({entry.name for entry in registry.entries(*run_registry.REMOVED_DOCKER_KINDS) if registry.owns(entry)}, commands.inspected())
        # Design M4: every name was read free before its launch, so none is left unresolved.
        self.assertEqual([], [entry.name for entry in registry.unresolved()])
        self.assertEqual({"container", "volume", "network", "image", "folder"}, {entry.kind for entry in registry.entries()})
        self.assertEqual([], [entry.name for entry in registry.entries("folder") if Path(entry.name).exists()])
        self.assertEqual([], [words for words in commands.sent if "down" in words or "rmi" in words])
        self.assertEqual([], [words for words in commands.sent if removes_an_image(words)], "a command removed an image tag")
        self.assertEqual(1, code)

    def test_the_run_saves_a_blocked_minimal_record_with_the_read_back_as_its_cleanup_and_nothing_that_a_command_printed(self) -> None:
        _, console, _ = self.drive()
        record = self.record()
        # Design M4: the one cleanup removes each name that the run read free, so the read-back is clean although the run was blocked.
        self.assertEqual(("blocked: a required step could not run", run_minimal.CLEAN), (record["outcome"], record["cleanup"]))
        self.assertEqual({*RUN_FILES, "stack_replay.py.txt"}, {path.name for path in self.folder().iterdir()})
        failed = [item for item in record["observations"] if not item["passed"]]
        self.assertEqual(
            ("a topic of the test stack could not be created", {"command exit code": 1}), (failed[0]["case"], failed[0]["values"].get("exit codes"))
        )
        # Besides the topic nothing fails it: every name was read free before its launch and the cleanup removed each (design M4).
        self.assertEqual([], [item["case"] if item["case"] != "teardown" else item["step"] for item in failed[1:]])
        self.assert_nothing_printed_is_saved(console)


@unittest.skipUnless(present("stream_features", "stack_replay"), SKIPPED)
class LocalStreamRun(DrivenRun):
    def drive(self) -> tuple[int, str, Commands]:
        module, replay = import_runner("stream_features"), import_runner("stack_replay")
        commands = Commands(self.root, "--create")
        code, console = self.run_main(module, ["--iteration"], self.stream_stand_ins(commands), commands, replay)
        return code, console, commands

    def test_every_resource_is_registered_before_its_command_and_the_run_saves_the_minimal_form(self) -> None:
        code, console, commands = self.drive()
        self.assertEqual([], commands.unregistered)
        registry = run_registry.Registry.load(self.folder() / "registry.jsonl")
        self.assertEqual({entry.name for entry in registry.entries(*run_registry.REMOVED_DOCKER_KINDS) if registry.owns(entry)}, commands.inspected())
        # Design M4: each volume was read free before its launch and marked, so none is left unresolved.
        self.assertEqual([], [entry.name for entry in registry.unresolved()])
        self.assertEqual(2, len(registry.entries("image")))
        self.assertEqual([], [words for words in commands.sent if removes_an_image(words)], "a command removed an image tag")
        self.assertEqual([], [entry.name for entry in registry.entries("folder") if Path(entry.name).exists()])
        # A listing before a creation names one container exactly; only the gate's own proof lists the project's containers.
        self.assertEqual([], [words for words in commands.sent if "down" in words or "rmi" in words or ("ps" in words and "--filter" not in words)])
        listings = [words for words in commands.sent if "ps" in words and not own_listing(words[words.index("docker") + 1 :])]
        self.assertEqual([], [words for words in listings if not after(words, "--filter").startswith("name=^/")])
        record = self.record()
        # Design M4: the one cleanup removes each name that the run read free, so the read-back is clean although the run was blocked.
        self.assertEqual(("blocked: a required step could not run", run_minimal.CLEAN, 1), (record["outcome"], record["cleanup"], code))
        self.assertEqual({*RUN_FILES, "stream_features.py.txt"}, {path.name for path in self.folder().iterdir()})
        self.assert_nothing_printed_is_saved(console)


class CatalogRefused(Engine):
    """An engine that refuses the removal of the catalog volume, as one that a container still mounts."""

    def __call__(self, words: list[str]) -> tuple[int, str]:
        if words[:2] == ["volume", "rm"] and words[-1].endswith("_nessie_rocks"):
            self.commands.append(list(words))
            return 1, ""
        return super().__call__(words)


class KeptEngine(Engine):
    """The engine at the end of a run: the snapshot volumes of the project are there with the project's label, and nothing else."""

    def __init__(self) -> None:
        super().__init__()
        self.asked: list[list[str]] = []

    def __call__(self, words: list[str]) -> tuple[int, str]:
        self.asked.append(words)
        return super().__call__(words)


@unittest.skipUnless(present("stream_features", "stack_replay"), SKIPPED)
class KeptStreamRun(DrivenRun):
    """A fully passing local run keeps the lake and catalog volumes, named in the read-back by their registry entries, and removes everything else. A run with
    one failing check keeps nothing."""

    def drive(
        self, passes: bool, tag: str = "", engine: Engine | None = None, *, load: bool = True, around_late: Any = None, after_late: Any = None
    ) -> tuple[int, Engine, Any]:
        catalog = deployed_catalog()
        module, replay = import_runner("stream_features"), import_runner("stack_replay")
        commands = Commands(self.root, "no command fails")
        engine = engine or KeptEngine()

        def late(stack: Any, record: run_minimal.MinimalRecord, *_: Any) -> None:
            for entry in stack.registry.entries("volume"):
                if entry.name.endswith(("_lake_warehouse", "_nessie_rocks")):
                    engine.add("volume", entry.name, entry.label)
            with around_late(stack) if around_late else contextlib.nullcontext():
                stack.one_off("--rm", "-T", "--no-deps", "replay", "health")
            stack.stream("late_events", f"stream_late_{stack.token}", "feature_ready")
            stack.one_off("--rm", "-T", "probe", "stand-in")
            if tag:
                made_tag(stack, catalog, tag)
            expected = "the late event is late_accepted, the very late event is too_late, and no other decision"
            record.check("late_events", "late and very late decisions", expected, passes)
            if after_late is not None:
                after_late(stack)

        self.enterContext(mock.patch.object(commands, "docker", engine))
        stand_ins = self.stream_stand_ins(commands) | {
            "seed_old_lifecycle": lambda _: 0,
            "registered_formats": lambda *_: {},
            "upgraded_lifecycle": lambda *_: None,
            "late_and_isolation": late,
            "NessieClient": lambda *_: catalog,
        }
        code, _ = self.run_main(module, ["--only", "late"], stand_ins, commands, replay)
        return code, engine, run_registry.Registry.load(self.folder() / "registry.jsonl") if load else None

    def test_a_proof_that_is_written_in_part_while_the_run_goes_on_blocks_it_and_leaves_the_cleanup_inconclusive(self) -> None:
        cut: list[bytes] = []

        @contextlib.contextmanager
        def fault(stack: Any) -> Iterator[None]:
            # The first one-off's container is read free before its launch (design M4): its free mark is the line that the disk cuts.
            with one_short_write(lambda written: written.startswith(b'{"event": "free"')) as made:
                try:
                    yield
                finally:
                    cut.extend(made)

        code, engine, _ = self.drive(passes=True, load=False, around_late=fault)
        record = self.record()
        self.assertEqual(1, len(cut))
        # Round 6, rule 2, and failure mode 31 of ``run_registry``: a ledger line that cannot be written starts no further removal or retry, and no retirement
        # can be written after it. The volumes stay and the cleanup says so.
        self.assertEqual(("blocked: a required step could not run", 1, run_minimal.LEFT), (record["outcome"], code, record["cleanup"]), record["observations"])
        self.assertEqual([], engine.removed(), "a removal ran on a registry that could not write its ledger line")

    def test_a_registry_write_that_a_step_passes_over_still_blocks_the_run_and_leaves_the_cleanup_inconclusive(self) -> None:
        def passed_over(stack: Any) -> None:
            # The last write of the run, after every volume was proved: a step takes its error and goes on.
            with one_short_write(lambda line: b'"event": "add"' in line), contextlib.suppress(Exception):
                stack.registry.add("branch", f"stream_extra_{stack.token}")

        code, engine, _ = self.drive(passes=True, load=False, after_late=passed_over)
        record = self.record()
        # Round 6, rule 2: the registry takes no further line, so the cleanup starts no removal: the volumes stay and the cleanup is inconclusive.
        self.assertEqual(("blocked: a required step could not run", 1, run_minimal.LEFT), (record["outcome"], code, record["cleanup"]), record["observations"])
        self.assertEqual([], engine.removed(), "a removal ran on a registry that could not write its ledger line")
        self.assertTrue(any(name.endswith("_nessie_rocks") for _, name in engine.held), "the catalog volume is not there")

    def test_a_passing_run_keeps_the_lake_and_catalog_volumes_only(self) -> None:
        code, engine, registry = self.drive(passes=True)
        record = self.record()
        self.assertEqual(("pass", run_minimal.CLEAN, 0), (record["outcome"], record["cleanup"], code), record["observations"])
        kept = sorted(name for kind, name in engine.held if kind == "volume")
        project = project_of(registry, "p8-stream")
        self.assertEqual([f"{project}_lake_warehouse", f"{project}_nessie_rocks"], kept)
        # Design M4: the one cleanup asks for each registered name but the kept ones, by name.
        registered = {entry.name for entry in registry.entries(*run_registry.DOCKER_KINDS)}
        self.assertEqual(([], []), ([name for name in engine.removed() if name in kept], [name for name in engine.removed() if name not in registered]))

    def test_a_passing_run_whose_confirmed_tag_is_not_at_its_hash_before_cleanup_is_no_pass_and_keeps_nothing(self) -> None:
        for fate in ("gone", "moved"):
            with self.subTest(fate):
                self.setUp()
                code, engine, _ = self.drive(passes=True, tag=fate)
                self.assertEqual(("fail", 1), (self.record()["outcome"], code), self.record()["observations"])
                self.assertEqual({}, engine.held)

    def test_a_passing_run_whose_tag_is_at_its_hash_keeps_the_volumes(self) -> None:
        code, engine, _ = self.drive(passes=True, tag="held")
        self.assertEqual(("pass", 0), (self.record()["outcome"], code), self.record()["observations"])
        self.assertEqual(2, len(engine.held))

    def test_a_run_with_a_failing_check_removes_the_volumes_too(self) -> None:
        code, engine, registry = self.drive(passes=False)
        record = self.record()
        self.assertEqual(("fail", run_minimal.CLEAN, 1), (record["outcome"], record["cleanup"], code))
        self.assertEqual({}, engine.held)
        self.assertEqual(2, len([name for name in engine.removed() if name.endswith(("_lake_warehouse", "_nessie_rocks"))]))

    def test_a_failing_run_with_a_tag_keeps_the_lake_volume_while_the_catalog_volume_cannot_be_removed(self) -> None:
        code, engine, registry = self.drive(passes=False, tag="held", engine=CatalogRefused())
        self.assertEqual(("fail", run_minimal.LEFT, 1), (self.record()["outcome"], self.record()["cleanup"], code))
        project = project_of(registry, "p8-stream")
        self.assertEqual({("volume", f"{project}_lake_warehouse"), ("volume", f"{project}_nessie_rocks")}, set(engine.held))


@unittest.skipUnless(present("stream_features", "stack_replay"), SKIPPED)
class LocalStreamTeardown(DrivenRun):
    RUN_HEX = "0123abcd"
    # A launch-unique project name (design M4): the stem, the run's token and eight hex digits.
    PROJECT = f"p8-stream-{RUN_HEX}-89abcdef"

    def teardown_run(self, engine: Engine) -> tuple[int, str, Commands]:
        module, replay = import_runner("stream_features"), import_runner("stack_replay")
        commands = Commands(self.root, "no command fails")
        self.enterContext(mock.patch.object(commands, "docker", engine))
        code, console = self.run_main(module, ["--teardown", self.PROJECT], self.stream_stand_ins(commands), commands, replay)
        return code, console, commands

    def kept_project(self, *, tag: bool = False, order: tuple[str, ...] = ("lake_warehouse", "nessie_rocks"), engine: Engine | None = None) -> Engine:
        """The registry of an earlier passing run, with its two volumes there, registered in ``order``, its branch and, with ``tag``, a tag at a confirmed
        hash."""
        folder = self.root / "runs" / "20261128T000000Z_stream_features_full_kept"
        folder.mkdir(parents=True)
        registry = run_registry.Registry(folder, self.RUN_HEX)
        label = f"{run_registry.COMPOSE_LABEL}={self.PROJECT}"
        engine = engine or Engine()
        for volume in order:
            registry.created(registry.add("volume", f"{self.PROJECT}_{volume}", label))
            engine.add("volume", f"{self.PROJECT}_{volume}", label)
        registry.add("branch", f"stream_control_{self.RUN_HEX}")
        if tag:
            registry.confirm(registry.add("tag", f"stream_features_{self.RUN_HEX}"), "2" * 64)
        return engine

    def test_the_lake_volume_stays_while_a_confirmed_tag_remains_and_the_catalog_volume_cannot_be_removed(self) -> None:
        for order in (("lake_warehouse", "nessie_rocks"), ("nessie_rocks", "lake_warehouse")):
            with self.subTest(first=order[0]):
                self.setUp()
                engine = self.kept_project(tag=True, order=order, engine=CatalogRefused())
                code, _, _ = self.teardown_run(engine)
                (folder,) = (self.root / "runs").glob("*_stream_features_teardown_*")
                record = json.loads((folder / "record.json").read_text())
                self.assertEqual(("fail", run_minimal.LEFT, 1), (record["outcome"], record["cleanup"], code))
                self.assertEqual({("volume", f"{self.PROJECT}_{volume}") for volume in order}, set(engine.held))
                self.assertEqual([], [name for name in engine.removed() if name.endswith("_lake_warehouse")])

    def test_the_catalog_volume_goes_before_the_lake_volume_whatever_the_order_they_were_registered_in(self) -> None:
        for order in (("lake_warehouse", "nessie_rocks"), ("nessie_rocks", "lake_warehouse")):
            with self.subTest(first=order[0]):
                self.setUp()
                engine = self.kept_project(tag=True, order=order)
                code, _, _ = self.teardown_run(engine)
                self.assertEqual((0, {}), (code, engine.held))
                self.assertEqual([f"{self.PROJECT}_nessie_rocks", f"{self.PROJECT}_lake_warehouse"], engine.removed())

    def test_a_project_with_no_registry_is_refused_with_the_fixed_fix_and_nothing_is_asked(self) -> None:
        engine = Engine()
        code, console, commands = self.teardown_run(engine)
        self.assertEqual((2, [], []), (code, engine.commands, commands.sent))
        self.assertIn("no run registry", console)
        self.assertIn("com.docker.compose.project", console)
        self.assertNotIn(self.RUN_HEX, console)
        self.assertFalse((self.root / "runs").exists() and any((self.root / "runs").iterdir()))

    def test_a_kept_project_is_removed_by_its_registry_only_and_read_back(self) -> None:
        engine = self.kept_project()
        code, _, _ = self.teardown_run(engine)
        (folder,) = (self.root / "runs").glob("*_stream_features_teardown_*")
        record = json.loads((folder / "record.json").read_text())
        self.assertEqual(("pass", run_minimal.CLEAN, 0), (record["outcome"], record["cleanup"], code), record["observations"])
        self.assertEqual({}, engine.held)
        self.assertEqual({f"{self.PROJECT}_lake_warehouse", f"{self.PROJECT}_nessie_rocks"}, set(engine.removed()))

    def test_a_volume_that_stays_makes_the_teardown_fail_with_what_remains_in_its_cleanup(self) -> None:
        engine = self.kept_project()
        engine.removal_code = 1
        code, _, _ = self.teardown_run(engine)
        (folder,) = (self.root / "runs").glob("*_stream_features_teardown_*")
        record = json.loads((folder / "record.json").read_text())
        self.assertEqual(("fail", run_minimal.LEFT, 1), (record["outcome"], record["cleanup"], code))


class Registries:
    """The registries that a host run reaches, by their address. Each keeps the versions of each artifact, refuses a version whose new field has no default or
    whose field changed its type, and notes each call that writes."""

    def __init__(self, module: Any) -> None:
        self.module = module
        self.writes: list[tuple[str, str, str]] = []
        self.rules: dict[str, str] = {}
        self.versions: dict[tuple[str, str, str], list[dict[str, Any]]] = {}

    def __call__(self, address: str, *_: Any) -> Any:
        return SimpleNamespace(
            timeout_seconds=30.0,
            global_rule=lambda: self.rules.get(address, self.module.COMPATIBILITY_RULE if ":8081/" in address else None),
            set_global_rule=lambda rule: self.rules.update({address: rule}),
            artifact_path=lambda group, artifact: f"{group}/{artifact}",
            register=lambda group, artifact, text: self.register(address, group, artifact, text),
            new_version=lambda group, artifact, version, text: self.new_version(address, group, artifact, version, text),
            request=lambda method, path: (200, {"count": len(self.versions[(address, *path.split("/")[:2])])}),
            schema_by_content_id=lambda number: json.dumps(schema_of(list(FORMATS)[number - 1])),
        )

    def register(self, address: str, group: str, artifact: str, text: str) -> None:
        self.writes.append((address, group, artifact))
        self.versions[(address, group, artifact)] = [json.loads(text)]

    def new_version(self, address: str, group: str, artifact: str, version: str, text: str) -> Any:
        self.writes.append((address, group, artifact))
        held = self.versions[(address, group, artifact)]
        known = {field["name"]: field["type"] for field in held[-1]["fields"]}
        for field in json.loads(text)["fields"]:
            if (field["name"] not in known and "default" not in field) or known.get(field["name"], field["type"]) != field["type"]:
                raise RegistryRefused("refused", status=400, name="RuleViolationException")
        held.append(json.loads(text))
        return SimpleNamespace(version=version)


# The answer of the replay image's ``formats`` command: each format with its subject and a content ID.
# The whole reply of the replay's formats command: one line, each format under its subject with its version and content ID (lead rule E6).
FORMATS_ANSWER = (
    json.dumps(
        {key: {"subject": found.subject, "version": "1", "content_id": number} for number, (key, found) in enumerate(FORMATS.items(), start=1)}, sort_keys=True
    )
    + "\n"
)
# The address of the run's own registry on the run's own network, as the engine gives it, the full ID of its container, and the address of the deployed
# registry on the platform network.
CONTAINER_ADDRESS = "172.30.0.9"
CONTAINER_ID = "a" * 64
DEPLOYED_ADDRESS = "172.18.0.2"
# What a case changes in the engine's replies about the run's own registry: for ``own``, ``network`` or ``deployed``, a function that changes the document in
# place or gives the text to answer instead.
FORGED: dict[str, Any] = {}


def engine_reply(kind: str, project: str) -> str:
    """The engine's reply of one kind about the run's own registry and the deployed one, which agree with each other unless ``FORGED`` changes one."""
    network = f"{project}_compat"
    try:
        subnet = str(ipaddress.ip_network(f"{CONTAINER_ADDRESS}/24", strict=False))
    except ValueError:
        subnet = "172.30.0.0/24"
    documents: dict[str, Any] = {
        "own": {"id": CONTAINER_ID, "project": project, "networks": {network: {"IPAddress": CONTAINER_ADDRESS}}},
        "network": {
            "Name": network,
            "Labels": {run_registry.COMPOSE_LABEL: project},
            "IPAM": {"Config": [{"Subnet": subnet}]},
            "Containers": {CONTAINER_ID: {"IPv4Address": f"{CONTAINER_ADDRESS}/24"}},
        },
        "deployed": {"surgical_risk_default": {"IPAddress": DEPLOYED_ADDRESS}},
    }
    forged = FORGED[kind](documents[kind]) if kind in FORGED else None
    return (forged if isinstance(forged, str) else json.dumps(documents[kind])) + "\n"


class HostCommands(Commands):
    """The commands of a host run: ``sudo -n docker ...``. The deployed broker holds the platform's topics and those that the run creates, and describes the
    deployed topics with their settings."""

    def __init__(self, root: Path, module: Any) -> None:
        super().__init__(root, "no command fails")
        self.module = module
        self.topics = set(DEPLOYED_TOPICS)
        # A listing that fails or answers blank with exit 0, and topics whose deletion is refused.
        self.broken_listing = False
        self.blank_listing = False
        self.stuck: set[str] = set()
        # The batch's project, which the name of the container of the run's own registry starts with.
        self.project = ""

    def __call__(self, program: str, arguments: list[str], **kwargs: Any) -> CompletedProcess[str]:
        launched()
        words = [program, *(without_daemon(arguments) if program == "sudo" else arguments)]
        self.sent.append(words)
        self.unregistered += [name for name in self.made_by(words) if name not in self.registered()]
        if (labels := self.made_labels(words)) is not None:
            return CompletedProcess(words, 0, labels, "")
        if (read := self.name_read(words)) is not None:
            return read
        output, error = "", f"{PRINTED}\n"
        if "compat_registry" in words and "--detach" in words:
            self.project = after(words, "--name").rsplit("-job-", 1)[0]
        if "--list" in words:
            if self.broken_listing:
                return CompletedProcess(words, 1, "", f"{PRINTED}\n")
            output = "" if self.blank_listing else "".join(f"{name}\n" for name in sorted(self.topics))
        elif "--create" in words:
            name = after(words, "--topic")
            self.unregistered += [name] if name not in self.registered() else []
            self.topics.add(name)
        elif "--delete" in words:
            if after(words, "--topic") in self.stuck:
                return CompletedProcess(words, 1, "", f"{PRINTED}\n")
            self.topics.discard(after(words, "--topic"))
        elif "--describe" in words:
            row = self.module.topic_rows()[after(words, "--topic")]
            output = f"PartitionCount: {row.partitions} " + ",".join(f"{key}={value}" for key, value in row.configs().items())
        elif "formats" in words and "--run-record" in words:
            output, error = FORMATS_ANSWER, results.line("exited_0")
        elif words[1:5] == ["-n", "docker", "network", "inspect"]:
            output = engine_reply("network", self.project)
        elif words[1:4] == ["-n", "docker", "inspect"] and "{{.Id}}" in words:
            output = f"{CONTAINER_ID}\n"
        elif any(".Config.Labels" in word for word in words):
            output = engine_reply("own", self.project)
        elif "{{json .NetworkSettings.Networks}}" in words:
            output = engine_reply("deployed", self.project)
        elif "--filter" in words and "ps" in words:
            output = "0123456789ab\n" if any("com.docker.compose.service" in word for word in words) else ""
        elif words[1:4] == ["-n", "docker", "inspect"]:
            output = "healthy\n"
        elif words[1:5] == ["-n", "docker", "image", "inspect"]:
            output = "sha256:" + "a" * 64 + "\n"
        # Docker answers a whole read of a container, a network or a listing with nothing on standard error; a diagnostic there makes the read no answer
        # (``WarnedReads`` of ``test_runner_stream_host``). Every other command prints the planted text there.
        docker_read = words[1:3] == ["-n", "docker"] and ("inspect" in words[3:5] or words[3:4] == ["ps"])
        return CompletedProcess(words, 0, output, "" if docker_read else error)


def deployed_catalog() -> Catalog:
    """The deployed catalog, which always holds its default branch."""
    catalog = Catalog()
    catalog.held["main"] = ("BRANCH", "0" * 64)
    return catalog


# What happens to the run's tag between its creation, at the hash that the catalog answered, and the cleanup.
TAGS = {"held": ("TAG", "2" * 64), "moved": ("TAG", "3" * 64), "replaced by a branch": ("BRANCH", "2" * 64), "gone": None}


def made_tag(stack: Any, catalog: Catalog, fate: str) -> None:
    tag = stack.registry.add("tag", f"stream_features_{stack.token}")
    stack.registry.confirm(tag, "2" * 64)
    found = TAGS[fate]
    if found is not None:
        catalog.held[tag.name] = found


@unittest.skipUnless(present("stream_host", "stream_features", "stack_replay"), SKIPPED)
class HostRun(DrivenRun):
    """``main`` of the host batch's late-event part with the deployed host stood in."""

    def drive(
        self, passes: bool, tag: str = "", catalog: Catalog | None = None, extra: dict[str, Any] | None = None
    ) -> tuple[int, str, HostCommands, Engine, Catalog, run_registry.Registry]:
        module = import_runner("stream_host")
        commands = HostCommands(self.root, module)
        engine = Engine()
        catalog = catalog or deployed_catalog()

        def late(stack: Any, record: run_minimal.MinimalRecord, *_: Any) -> None:
            stack.new_input_topic("late")
            stack.new_output_topic("late")
            branch = f"stream_late_{stack.token}"
            stack.stream("late_events", branch, f"feature_ready_p8h_{stack.token}_late")
            catalog.held[branch] = ("BRANCH", "1" * 64)
            if tag:
                made_tag(stack, catalog, tag)
            stack.one_off("--rm", "-T", "probe", branch)
            # What the other cases of a batch start: the replay, and the registry of the run's own for the compatibility probes.
            stack.one_off("--rm", "-T", "--no-deps", "replay", "health")
            if not any("compat_registry" in words for words in commands.sent):
                stack.start_detached("compat_registry")
            for entry in stack.registry.entries("volume"):
                if entry.name.endswith("_lake_warehouse"):
                    engine.add("volume", entry.name, entry.label)
            expected = "the late event is late_accepted, the very late event is too_late, and no other decision"
            record.check("late_events", "late and very late decisions", expected, passes)

        def folders(work: Path, *_: Any) -> tuple[Path, ...]:
            made = tuple(work / name for name in ("landed", "run", "probe", "features"))
            for path in made:
                path.mkdir()
            return made

        limits = "MEM_LIMIT_REPLAY=2048m\nMEM_LIMIT_SPARK_SILVER=4096m\n"
        stand_ins = {
            "EVIDENCE_ROOT": self.root / "runs",
            "run_command": commands,
            "host_docker": lambda *_: engine,
            "fill_landed_cache": lambda *_: {"clinical_data.csv": self.table},
            "read_source_manifest": lambda: SimpleNamespace(commit="a" * 40, files={}),
            "read_placed_record": lambda _: {},
            "source_problems": lambda *_: [],
            "deployed_images": lambda _: ("replay@sha256:" + "c" * 64, "spark@sha256:" + "d" * 64),
            "prepare_folders": folders,
            "read_deployed": lambda _, name: limits if name == "limits.env" else "",
            "read_available_mib": lambda: 10**6,
            "deployed_files_problems": lambda *_: [],
            "RegistryClient": lambda *_: SimpleNamespace(global_rule=lambda: module.COMPATIBILITY_RULE, set_global_rule=lambda _: None, timeout_seconds=30.0),
            "NessieClient": lambda *_: catalog,
            "registered_formats": lambda *_, **__: {},
            "late_and_isolation": late,
        }
        stand_ins |= extra or {}
        code, console = self.run_main(module, ["--landed-cache", str(self.root), "--only", "late"], stand_ins, commands)
        return code, console, commands, engine, catalog, run_registry.Registry.load(self.folder() / "registry.jsonl")

    def test_a_passing_run_registers_before_it_makes_and_keeps_only_the_lake_volume_and_its_branch(self) -> None:
        code, console, commands, engine, catalog, registry = self.drive(passes=True)
        record = self.record()
        self.assertEqual(("pass", run_minimal.CLEAN, 0), (record["outcome"], record["cleanup"], code), record["observations"])
        self.assertEqual([], commands.unregistered)
        self.assertEqual(DEPLOYED_TOPICS, commands.topics)
        self.assertEqual([("volume", f"{project_of(registry, 'p8-host')}_lake_warehouse")], list(engine.held))
        self.assertEqual(["main", f"stream_late_{registry.run}"], sorted(catalog.held))
        self.assertEqual(2, len(registry.entries("topic")))
        self.assertEqual({*RUN_FILES, "stream_host.py.txt"}, {path.name for path in self.folder().iterdir()})
        self.assert_nothing_printed_is_saved(console)
        steps = [json.loads(line)["step"] for line in (self.folder() / "journal.jsonl").read_text().splitlines()]
        self.assertLess(steps.index(run_minimal.REMOVAL_STEPS["container"]), steps.index(run_minimal.REMOVAL_STEPS["topic"]))
        deployed = [words for words in commands.sent if "surgical_risk" in words]
        self.assertEqual([], [words for words in deployed if "exec" not in words])

    def test_the_compatibility_probes_go_to_a_registry_of_the_run_and_never_to_the_deployed_one(self) -> None:
        module = import_runner("stream_host")
        registries = Registries(module)
        code, console, commands, _, _, registry = self.drive(passes=True, extra={"RegistryClient": registries, "registered_formats": module.registered_formats})
        record = self.record()
        self.assertEqual(("pass", 0), (record["outcome"], code), record["observations"])
        deployed, own = "http://127.0.0.1:8081/apis/registry/v3", f"http://{CONTAINER_ADDRESS}:8080/apis/registry/v3"
        probes = {f"probe_{registry.run}", f"waveform_probe_{registry.run}"}
        self.assertEqual([], [write for write in registries.writes if write[0] == deployed])
        self.assertEqual({(own, "compat_probe", artifact) for artifact in probes}, set(registries.writes))
        self.assertEqual({own: module.COMPATIBILITY_RULE}, registries.rules)
        (started,) = [words for words in commands.sent if "compat_registry" in words and "--detach" in words]
        self.assertIn(after(started, "--name"), [entry.name for entry in registry.entries("container") if registry.owns(entry)])
        # The run's own network is in the registry before the service that makes it starts, and the address was asked of that container by its full ID.
        self.assertEqual([f"{project_of(registry, 'p8-host')}_compat"], [entry.name for entry in registry.entries("network")])
        self.assertTrue([words for words in commands.sent if words[-1] == CONTAINER_ID and any(".Config.Labels" in word for word in words)])
        cases = [item["case"] for item in record["observations"]]
        self.assertIn("compatibility", cases)
        self.assertNotIn(CONTAINER_ADDRESS, console + (self.folder() / "record.json").read_text() + (self.folder() / "log.txt").read_text())

    def test_a_run_s_own_registry_with_no_usable_address_blocks_the_run_before_any_probe(self) -> None:
        module = import_runner("stream_host")
        for address in ("", "8.8.8.8", "not an address", "127.0.0.1", "169.254.7.7", str(ipaddress.IPv4Address(0)), DEPLOYED_ADDRESS):
            with self.subTest(address=address):
                self.setUp()
                registries = Registries(module)
                with mock.patch(f"{__name__}.CONTAINER_ADDRESS", address):
                    code, _, _, _, _, _ = self.drive(passes=True, extra={"RegistryClient": registries, "registered_formats": module.registered_formats})
                record = self.record()
                self.assertEqual(("blocked: a required step could not run", 1), (record["outcome"], code), record["observations"])
                self.assertEqual([], registries.writes)

    def test_an_address_that_is_not_shown_to_be_the_run_s_own_container_on_the_run_s_own_network_takes_no_write(self) -> None:
        """Each reply of the engine is changed in one way, while the others still name a private address."""
        module = import_runner("stream_host")
        cases: dict[str, tuple[str, Any]] = {
            "another container": ("own", lambda found: found.update(id="b" * 64)),
            "another project's container": ("own", lambda found: found.update(project="surgical_risk")),
            "also on the platform network": ("own", lambda found: found["networks"].update(surgical_risk_default={"IPAddress": "172.18.0.9"})),
            "on the platform network only": ("own", lambda found: found.update(networks={"surgical_risk_default": {"IPAddress": CONTAINER_ADDRESS}})),
            "a loopback address that the network does not hold": (
                "own",
                lambda found: next(iter(found["networks"].values())).update(IPAddress="127.0.0.1"),
            ),
            "a bare address in place of the document": ("own", lambda _: "127.0.0.1"),
            "another network": ("network", lambda found: found.update(Name="surgical_risk_default")),
            "a network of another project": ("network", lambda found: found.update(Labels={run_registry.COMPOSE_LABEL: "surgical_risk"})),
            "the container not on the network": ("network", lambda found: found.update(Containers={})),
            "a second endpoint on the network": ("network", lambda found: found["Containers"].update({"b" * 64: {"IPv4Address": "172.30.0.10/24"}})),
            "another address for the container": ("network", lambda found: found["Containers"][CONTAINER_ID].update(IPv4Address="172.30.0.10/24")),
            "outside the network's subnet": ("network", lambda found: found.update(IPAM={"Config": [{"Subnet": "172.31.0.0/24"}]})),
            "a network reply that is no document": ("network", lambda _: ""),
            "no deployed address": ("deployed", lambda found: found.clear()),
            "a blank deployed address": ("deployed", lambda found: found["surgical_risk_default"].update(IPAddress="")),
            "a deployed reply that is no document": ("deployed", lambda _: "[]"),
        }
        for case, (kind, change) in cases.items():
            with self.subTest(case):
                self.setUp()
                registries = Registries(module)
                with mock.patch.dict(FORGED, {kind: change}):
                    code, console, _, _, _, _ = self.drive(passes=True, extra={"RegistryClient": registries, "registered_formats": module.registered_formats})
                record = self.record()
                self.assertEqual(("blocked: a required step could not run", 1), (record["outcome"], code), record["observations"])
                self.assertEqual(([], {}), (registries.writes, registries.rules))
                self.assertIn(module.NO_OWN_ADDRESS, [item["case"] for item in record["observations"]])
                self.assertNotIn("127.0.0.1", console)

    def test_a_run_s_own_registry_that_never_answers_blocks_the_run_at_its_deadline(self) -> None:
        module = import_runner("stream_host")

        def silent() -> None:
            raise RegistryError("the registry gave no answer")

        deployed = SimpleNamespace(global_rule=lambda: module.COMPATIBILITY_RULE)
        own = SimpleNamespace(global_rule=silent, timeout_seconds=30.0)
        extra = {"RegistryClient": lambda address: deployed if ":8081/" in address else own, "COMPAT_START_SECONDS": 0, "COMPAT_POLL_SECONDS": 0}
        code, _, _, _, _, _ = self.drive(passes=True, extra=extra)
        record = self.record()
        self.assertEqual(("blocked: a required step could not run", 1), (record["outcome"], code), record["observations"])
        self.assertIn(module.OWN_REGISTRY_SILENT, [item["case"] for item in record["observations"]])

    def test_a_failing_run_removes_its_volumes_and_topics_and_keeps_a_branch_whose_hash_it_never_confirmed(self) -> None:
        code, _, commands, engine, catalog, registry = self.drive(passes=False)
        record = self.record()
        self.assertEqual(("fail", run_minimal.LEFT, 1), (record["outcome"], record["cleanup"], code))
        self.assertEqual({}, engine.held)
        self.assertEqual(DEPLOYED_TOPICS, commands.topics)
        self.assertEqual((["main", f"stream_late_{registry.run}"], []), (sorted(catalog.held), catalog.deleted))

    def test_a_passing_run_keeps_its_tag_at_the_hash_that_the_catalog_answered(self) -> None:
        code, _, _, engine, catalog, registry = self.drive(passes=True, tag="held")
        self.assertEqual(("pass", run_minimal.CLEAN, 0), (self.record()["outcome"], self.record()["cleanup"], code), self.record()["observations"])
        self.assertEqual(([], TAGS["held"]), (catalog.deleted, catalog.held[f"stream_features_{registry.run}"]))
        self.assertEqual([("volume", f"{project_of(registry, 'p8-host')}_lake_warehouse")], list(engine.held))

    def test_a_passing_run_whose_confirmed_tag_is_not_at_its_hash_before_cleanup_is_no_pass(self) -> None:
        for fate in ("gone", "moved", "replaced by a branch"):
            with self.subTest(fate):
                self.setUp()
                code, _, commands, engine, catalog, registry = self.drive(passes=True, tag=fate)
                record = self.record()
                self.assertEqual(("fail", 1), (record["outcome"], code), record["observations"])
                # A tag that is gone is proven absent, so the lake volume goes; a tag that is there and not the run's keeps it.
                kept = [] if fate == "gone" else [("volume", f"{project_of(registry, 'p8-host')}_lake_warehouse")]
                self.assertEqual(kept, list(engine.held))
                self.assertEqual([], catalog.deleted)

    def test_a_failing_run_whose_tag_stays_after_a_deletion_that_answered_success_keeps_the_lake_volume(self) -> None:
        class Lying(Catalog):
            def delete_reference(self, name: str, hash_value: str, kind: str | None = None) -> None:
                self.deleted.append((name, hash_value))

        catalog = Lying()
        catalog.held["main"] = ("BRANCH", "0" * 64)
        code, _, _, engine, _, registry = self.drive(passes=False, tag="held", catalog=catalog)
        self.assertEqual(("fail", run_minimal.LEFT, 1), (self.record()["outcome"], self.record()["cleanup"], code))
        self.assertEqual([("volume", f"{project_of(registry, 'p8-host')}_lake_warehouse")], list(engine.held))
        self.assertEqual([], [words for words in engine.removed() if words.endswith("_lake_warehouse")])


@unittest.skipUnless(present("stream_host", "stream_features", "stack_replay"), SKIPPED)
class HostTeardown(DrivenRun):
    RUN_HEX = "0123abcd"
    # A launch-unique project name (design M4): the stem, the run's token and eight hex digits.
    PROJECT = f"p8-host-{RUN_HEX}-89abcdef"
    LAKE = f"{PROJECT}_lake_warehouse"

    def kept_project(self, *, confirm_tag: bool) -> tuple[Engine, Catalog]:
        folder = self.root / "runs" / "20261128T000000Z_stream_host_full_kept"
        folder.mkdir(parents=True)
        registry = run_registry.Registry(folder, self.RUN_HEX)
        label = f"{run_registry.COMPOSE_LABEL}={self.PROJECT}"
        engine, catalog = Engine(), deployed_catalog()
        registry.created(registry.add("volume", self.LAKE, label))
        engine.add("volume", self.LAKE, label)
        registry.created(registry.add("topic", f"replay_events_p8h_{self.RUN_HEX}_late"))
        tag = registry.add("tag", f"stream_features_{self.RUN_HEX}")
        if confirm_tag:
            registry.confirm(tag, "2" * 64)
        catalog.held[tag.name] = ("TAG", "2" * 64)
        return engine, catalog

    def teardown_run(self, engine: Engine, catalog: Catalog, prepare: Any = lambda _commands: None) -> tuple[int, str, HostCommands]:
        module = import_runner("stream_host")
        commands = HostCommands(self.root, module)
        prepare(commands)
        stand_ins = {
            "EVIDENCE_ROOT": self.root / "runs",
            "run_command": commands,
            "host_docker": lambda *_: engine,
            "NessieClient": lambda *_: catalog,
        }
        code, console = self.run_main(module, ["--teardown", self.PROJECT], stand_ins, commands)
        return code, console, commands

    def saved(self) -> dict[str, Any]:
        (folder,) = (self.root / "runs").glob("*_stream_host_teardown_*")
        found: dict[str, Any] = json.loads((folder / "record.json").read_text())
        return found

    def test_a_project_with_no_registry_is_refused_with_the_fixed_fix_before_any_command(self) -> None:
        engine = Engine()
        code, console, commands = self.teardown_run(engine, Catalog())
        self.assertEqual((2, [], []), (code, engine.commands, commands.sent))
        self.assertIn("no run registry", console)
        self.assertNotIn(self.RUN_HEX, console)

    def test_a_kept_project_loses_its_tag_at_the_confirmed_hash_and_its_volume(self) -> None:
        engine, catalog = self.kept_project(confirm_tag=True)
        code, _, commands = self.teardown_run(engine, catalog)
        record = self.saved()
        self.assertEqual(("pass", run_minimal.CLEAN, 0), (record["outcome"], record["cleanup"], code), record["observations"])
        self.assertEqual(({}, [(f"stream_features_{self.RUN_HEX}", "2" * 64)]), (engine.held, catalog.deleted))
        self.assertEqual(DEPLOYED_TOPICS, commands.topics)

    def test_the_network_of_the_run_s_own_registry_is_removed_by_its_entry_and_read_back(self) -> None:
        engine, catalog = self.kept_project(confirm_tag=True)
        registry = run_registry.Registry.load(self.root / "runs" / "20261128T000000Z_stream_host_full_kept" / "registry.jsonl")
        label = f"{run_registry.COMPOSE_LABEL}={self.PROJECT}"
        registry.created(registry.add("network", f"{self.PROJECT}_compat", label))
        engine.add("network", f"{self.PROJECT}_compat", label)
        code, _, _ = self.teardown_run(engine, catalog)
        self.assertEqual(("pass", run_minimal.CLEAN, 0, {}), (self.saved()["outcome"], self.saved()["cleanup"], code, engine.held))

    def test_a_topic_still_on_the_broker_is_deleted_by_its_name_and_the_platforms_topics_are_never_sent(self) -> None:
        engine, catalog = self.kept_project(confirm_tag=True)
        left = f"replay_events_p8h_{self.RUN_HEX}_late"
        code, _, commands = self.teardown_run(engine, catalog, lambda commands: commands.topics.add(left))
        self.assertEqual((0, DEPLOYED_TOPICS), (code, commands.topics))
        self.assertEqual([left], [after(words, "--topic") for words in commands.sent if "--delete" in words])

    def test_a_topic_that_stays_or_a_listing_that_fails_fails_the_teardown(self) -> None:
        left = f"replay_events_p8h_{self.RUN_HEX}_late"
        for name, prepare in (
            ("stays", lambda commands: (commands.topics.add(left), commands.stuck.add(left))),
            ("listing fails", lambda commands: setattr(commands, "broken_listing", True)),
        ):
            with self.subTest(name):
                self.setUp()
                engine, catalog = self.kept_project(confirm_tag=True)
                code, console, _ = self.teardown_run(engine, catalog, prepare)
                record = self.saved()
                self.assertEqual(("fail", run_minimal.LEFT, 1), (record["outcome"], record["cleanup"], code))
                self.assertNotIn(PRINTED, console)

    def assert_left(self, code: int, console: str) -> None:
        record = self.saved()
        self.assertEqual(("fail", run_minimal.LEFT, 1), (record["outcome"], record["cleanup"], code), record["observations"])
        self.assertNotIn(PRINTED, console)

    def test_a_blank_broker_listing_with_exit_0_is_no_proof_that_a_topic_is_gone(self) -> None:
        engine, catalog = self.kept_project(confirm_tag=True)
        left = f"replay_events_p8h_{self.RUN_HEX}_late"

        def hide(commands: HostCommands) -> None:
            commands.topics.add(left)
            commands.blank_listing = True

        code, console, _ = self.teardown_run(engine, catalog, hide)
        self.assert_left(code, console)

    def test_a_page_of_references_whose_has_more_is_not_true_or_false_or_a_listing_without_main_is_no_answer(self) -> None:
        hidden = f"stream_late_{self.RUN_HEX}"
        main = [{"type": "BRANCH", "name": "main", "hash": "0" * 64}]
        pages = {
            "has more as a text": {"references": main, "hasMore": "true", "token": "1"},
            "has more is missing": {"references": main},
            "a blank listing": {"references": [], "hasMore": False},
        }
        for case, page in pages.items():
            with self.subTest(case):
                self.setUp()
                engine, catalog = self.kept_project(confirm_tag=True)
                registry = run_registry.Registry.load(self.root / "runs" / "20261128T000000Z_stream_host_full_kept" / "registry.jsonl")
                # As the job that makes it left it: it came back, with no hash.
                registry.end_creation(registry.add("branch", hidden), 0)
                catalog.held[hidden] = ("BRANCH", "1" * 64)
                self.enterContext(mock.patch.object(catalog, "request", lambda *_a, page=page: page))
                code, console, _ = self.teardown_run(engine, catalog)
                self.assert_left(code, console)

    def test_a_tag_is_proven_absent_by_a_read_before_the_lake_volume_is_removed(self) -> None:
        def stays(catalog: Catalog) -> None:
            self.enterContext(mock.patch.object(catalog, "delete_reference", lambda *_: None))

        def unreadable(catalog: Catalog) -> None:
            def refuse(*_: Any) -> None:
                raise NessieError("refused", status=500)

            def delete(name: str, hash_value: str, kind: str | None = None) -> None:
                del catalog.held[name]
                self.enterContext(mock.patch.object(catalog, "reference", refuse))

            self.enterContext(mock.patch.object(catalog, "delete_reference", delete))

        for case, fault in (("the deletion answers success and the tag stays", stays), ("the read after the deletion fails", unreadable)):
            with self.subTest(case):
                self.setUp()
                engine, catalog = self.kept_project(confirm_tag=True)
                fault(catalog)
                code, console, _ = self.teardown_run(engine, catalog)
                self.assert_left(code, console)
                self.assertEqual(([("volume", self.LAKE)], []), (list(engine.held), engine.removed()))

    def test_a_tag_that_cannot_be_deleted_keeps_the_lake_volume_and_fails(self) -> None:
        engine, catalog = self.kept_project(confirm_tag=False)
        code, _, _ = self.teardown_run(engine, catalog)
        record = self.saved()
        self.assertEqual(("fail", run_minimal.LEFT, 1), (record["outcome"], record["cleanup"], code))
        self.assertEqual(([("volume", self.LAKE)], []), (list(engine.held), catalog.deleted))


@unittest.skipUnless(present("stream_host", "stream_features", "stack_replay"), SKIPPED)
class DeployedBroker(unittest.TestCase):
    """The host batch cannot stop or start the deployed broker: that case is a separate procedure."""

    def test_the_broker_takes_the_topic_and_offset_tools_only(self) -> None:
        module = import_runner("stream_host")
        for words in (("stop", "kafka"), ("start", "kafka"), ("restart", "kafka")):
            with self.subTest(words=words), self.assertRaises(module.PlatformRefusal):
                module.compose_target(words)
        self.assertEqual("platform", module.compose_target(("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--list")))

    def test_the_flag_that_named_the_broker_is_gone(self) -> None:
        module = import_runner("stream_host")
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            module.parse_arguments(["--landed-cache", "x", "--allow-deployed-restart=kafka"])


if __name__ == "__main__":
    unittest.main()
