"""The catalog proof, the retention and the Bronze runners in the minimal form: what each registers, how its teardown asks and what it never does.

The runners are Git-ignored, so each case skips a runner that is not here. Docker, Nessie, Trino and the live host are stand-ins: nothing runs.

Failure modes covered here:

- A runner made a container, a volume, an image tag, a network, a folder or a branch before its registry held it, so a stop between the two left it with no
  trace.
- A teardown removed a resource by a name of a listing or a reply, or did not ask the engine about a registered one by its exact name.
- The catalog proof stopped, restarted or recreated the deployed Trino, or still took the flag that allowed it.
- A branch that nothing confirmed was deleted, or a branch was deleted at a head that the run did not take from a job's reply, a creation, a merge or the one
  read after the job's fixed line.
- A stalled step deleted its branch to run again, or a stalled job ran again while its container was not proven gone.
- The Bronze host run deleted the tag that it keeps, or kept a tag that it did not verify and still said that nothing was left.
- A hash, a snapshot ID, a name or a count that a job or Nessie replied reached a record.
- A local run started while a resource of one of its names was there (an earlier run with the same token), and then claimed and removed it; or a sweep after a
  command claimed by its labels a resource that no command that the run sent could have made.
- An ``up`` was marked as sent before the stop controller admitted its process, so a stop that came while its program was found, or a program that could
  not start, left the mark, and the sweep after it claimed a container of the run's name and label that something else made.
"""

from __future__ import annotations

import ast
import collections
import contextlib
import functools
import hashlib
import io
import json
import re
import runpy
import signal
import sys
import tempfile
import tokenize
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

import yaml

from scripts import results
from scripts.process import TimeoutExpired, run_command
from scripts.sample.candidates import CANDIDATES_FILE, RELEASE_FILE, read_candidates
from scripts.stack.limits import load_limits
from scripts.stack.nessie import NessieClient
from scripts.stack.spark_slot import SLOT_NAME, SlotBusy, SlotError
from scripts.stack.trino import TrinoClient
from spark import bronze_clinical_lab as clinical_job
from spark import bronze_clinical_lab_run as clinical_run
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import (
    data_cache,
    local_secrets,
    proven_gate,
    reconcile_sample,
    run_data,
    run_minimal,
    run_registry,
    run_save,
    silver_labels_cases,
)
from tests.fast.engine_one_off import OneOffEngine, docker_words
from tests.fast.gate_stand_in import bare
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.host_nessie_stand_in import HostNessie
from tests.fast.inherited_support import asks_for_running, nothing_ran
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner, present
from tests.fast.spark_engine import separate_runs, with_a_free_slot
from tests.fast.stand_in_data_cache import isolated
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_run_registry import SlotEngine, inspect_reply, made_by
from tests.fast.test_runner_bronze_decode import comparison_line

SKIPPED = "the runners are Git-ignored and not in this checkout"
RUN = "0a1b2c3d"


@contextlib.contextmanager
def owners_given() -> Iterator[None]:
    """The stand-in engine runs the one-off that gives the secret files to their owners and changes none (no root, no engine), so the host's read of the owners
    is stood in as holding, and its image declares no volume. ``tests/fast/test_local_secrets.py`` proves both reads, and that a container that changes
    nothing fails the run."""
    with mock.patch.object(local_secrets.LocalSecrets, "differing", lambda _: []), mock.patch.object(local_secrets, "image_volumes", lambda *_: []):
        yield


# A count of the cases of a set or of a fixture, in words.
FIXTURE_COUNT = re.compile(r"\b(?:[Tt]hree|[Ff]our|[Ff]ive|[Tt]hirteen)\s+(?:[A-Za-z-]+\s+){0,2}?(?:cases?|values)\b")


# The words that speak of held-out or test-set data, and the numbers, in digits or in words, that a sentence with one of them may not hold. A number that is
# joined to a word by a hyphen or a dot (SHA-256, a version) is part of that word.
HELD_OUT_WORDS = re.compile(r"\bheld[- ]out\b|\btest[- ]set|\btest (?:patient|case|slot|split|row)|\bheld (?:patient|case|row)", re.IGNORECASE)
ANY_NUMBER = re.compile(
    r"(?<![A-Za-z0-9_.-])(?:[0-9]+|zero|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|"
    r"nineteen|twenty|single|both)(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
# A held-out case or patient that is spoken of as the only one (the, sole, only, lone) says how many there are.
THE_ONLY_ONE = re.compile(r"\b(?:the|sole|only|lone) (?:held[- ]out|held) (?:case|patient)(?!s)(?! numbers)", re.IGNORECASE)


def held_out_sizes(texts: list[str]) -> list[str]:
    """Each sentence of ``texts`` that speaks of held-out or test-set data and says how much of it there is: by a number beside those words, or by speaking of
    a held-out case or patient as the only one."""
    found = []
    for text in texts:
        for sentence in re.split(r"(?<=[.!?;])\s+", " ".join(text.split())):
            if HELD_OUT_WORDS.search(sentence) and (ANY_NUMBER.search(sentence) or THE_ONLY_ONE.search(sentence)):
                found.append(sentence)
    return found


def saved_texts(name: str, content: str) -> list[str]:
    """The texts of a saved evidence file: each string and key of a JSON document, or each string constant and comment of a copied script. A string that is a
    program of its own, such as a stand-in that runs in a container, gives its own strings and comments."""
    if name.endswith(".json"):
        pending, texts = [json.loads(content)], []
        while pending:
            item = pending.pop()
            if isinstance(item, str):
                texts.append(item)
            elif isinstance(item, dict):
                pending += [*item, *item.values()]
            elif isinstance(item, list):
                pending += item
        return texts
    constants = []
    for node in ast.walk(ast.parse(content)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            constants += saved_texts(name, node.value) if node.value.lstrip().startswith("import ") else [node.value]
    comments = [token.string.lstrip("# ") for token in tokenize.generate_tokens(io.StringIO(content).readline) if token.type == tokenize.COMMENT]
    return [*constants, " ".join(comments)]


def fixture_numbers(name: str) -> set[int]:
    """Every case number, patient number and planted number of the runner's fixtures, and the case numbers of the candidate list's test slots."""
    tests = {item.case for item in read_candidates(CANDIDATES_FILE) if item.slot.endswith("_test")}
    if name == "silver_reconcile":
        sample = reconcile_sample
        planted = {int(sample.APPENDED_CASE), int(sample.OTHER_PATIENT)}
        return {*sample.CASES, sample.HELD_CASE, sample.NUMERIC_CASE, sample.FAULT_CASE, *planted, *tests}
    cases = silver_labels_cases
    planted = {cases.NEW_CASE, int(cases.NEW_SUBJECT), cases.DEVELOPMENT_BASE, cases.HELD_OUT_BASE}
    return {*cases.development_ids(), *cases.held_out_ids(), *planted, *tests}


def minimal(module: Any, slug: str) -> run_minimal.MinimalRecord:
    """The runner's minimal record, with the runner's gated checks when it has them."""
    return run_minimal.MinimalRecord(feature="test", slug=slug, rerun="none", sources=(Path(module.__file__),), gated=getattr(module, "GATED_CHECKS", None))


def registry_in(case: unittest.TestCase, token: str = RUN) -> run_registry.Registry:
    return run_registry.Registry(Path(case.enterContext(tempfile.TemporaryDirectory(prefix="minimal_"))), token)


def failed(record: Any) -> list[str]:
    return [item.case for item in record.observations if not item.passed]


def owned(entries: run_registry.Registry) -> list[str]:
    return [entry.name for entry in entries.entries(*run_registry.REMOVED_DOCKER_KINDS) if entries.owns(entry)]


# The runners whose warehouse volume a one-off gives its owner before the secret files are given.
CHOWN_RUNNERS = ("catalog_proof", "snapshot_retention", "bronze_decode", "bronze_clinical_lab")
# The fixed case of the setup check of that one-off's exit.
VOLUME_OWNER = "warehouse volume owner"
# The setup check of the images of a run's one-off containers (round 7 item 12).
IMAGES_CASE = "every image of the run's one-off containers is on the machine that runs them"


def only_created_after_125(found: dict[str, Any]) -> dict[str, Any]:
    """The engine's state of a one-off whose start the engine refused with exit 125: created, never run, with no exit of its own."""
    return {**found, "Status": "created", "ExitCode": 0} if found["ExitCode"] == 125 else found


class LocalMains(unittest.TestCase):
    """``main`` of each local runner with Docker stood in, up to its first service, which fails to start."""

    def setUp(self) -> None:
        separate_runs(self)

    def drive(
        self,
        name: str,
        patches: Callable[[Any, Path], list[Any]],
        argv: tuple[str, ...] = (),
        refused: Callable[[list[str]], bool] = lambda arguments: "up" in arguments,
        cleanup: str | None = run_minimal.CLEAN,
        built: bool = True,
        outcome: str = "fail",
        lazy: tuple[str, ...] = (),
        there: dict[tuple[str, str], str] | None = None,
        appears: dict[tuple[str, str], str] | None = None,
        unstarted: str = "",
        stopped: str = "",
        survives: str = "",
        absent_images: tuple[str, ...] = (),
    ) -> tuple[dict[str, Any], run_registry.Registry, list[str]]:
        """``main`` of the runner ``name`` with the run's token ``RUN``. ``there`` are resources, by kind and name with their label, that the engine holds
        before the run; ``appears`` are resources that are there from the first ``up`` on, as if something else made them. Neither is the run's: the engine
        must hold both after it, and nothing else. The ``up`` of the service ``unstarted`` never starts its process: the program is not found. A stop comes
        while the program of the ``up`` of the service ``stopped`` is found, so the stop controller refuses to start it. Every other Docker command starts a
        process through the project's launcher, as a real command does, which the stop rule admits. The one-off container named ``survives`` exits 125 and
        stays there, running with its name and label, as when the engine refused it after its create. Every image that the run reads by its ID is on this
        computer but those of ``absent_images``."""
        private_tempdir(self)
        module = import_runner(name)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"minimal_{name}_")))
        (root / "compose").symlink_to(ROOT / "compose")
        asked: list[list[str]] = []
        self.commands: list[list[str]] = []
        unregistered: list[str] = []

        def registered() -> set[str]:
            (path,) = (root / "runs").glob("*/registry.jsonl")
            return {line["name"] for line in map(json.loads, path.read_text().splitlines()) if line["event"] == "add"}

        def make(words: list[str]) -> None:
            """Note each name that a create command gives, which must be registered by then."""
            names = [words[words.index(flag) + 1] for flag in ("--name", "--tag") if flag in words and words[words.index(flag) + 1] != SLOT_NAME]
            names += [words[-1]] if words[:2] == ["volume", "create"] else []
            if "--project-name" in words and "up" in words:
                names.append(f"{words[words.index('--project-name') + 1]}-{words[-1]}-1")
            if words[:1] == ["run"] and "--name" not in words:
                unregistered.append("a container with no name")
            known = registered() if names else set()
            unregistered.extend(item for item in names if item not in known)

        # The engine holds the Spark slot's container of a one-off as a real engine does, so that a launch's reads of the slot see it and its removal ends it.
        held = self.held = SlotEngine()
        for (kind, item), label in (there or {}).items():
            held.add(kind, item, label)
        # The owner of each volume's root that a root one-off of ``chown`` gave it, which the gate's one-off of ``stat`` reads back.
        owners: dict[str, str] = {}

        def volume_of(arguments: list[str]) -> str:
            return arguments[arguments.index("--volume") + 1].split(":", 1)[0] if "--volume" in arguments else ""

        def entrypoint(arguments: list[str]) -> str:
            return arguments[arguments.index("--entrypoint") + 1] if arguments[:1] == ["run"] and "--entrypoint" in arguments else ""

        def command(program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            if program != "docker":
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            if asks_for_running(arguments):
                # The reads of what ran before the run (``inherited_workloads``): the engine of this stand-in holds none that the run did not make.
                launched()
                make(arguments)
                self.commands.append(arguments)
                code, out, err = nothing_ran(arguments)
                return SimpleNamespace(returncode=code, stdout=out, stderr=err)
            if arguments[1:2] == ["inspect"] or arguments[:2] == ["ps", "--all"]:
                # A read through the runner's own launcher, as the read of a one-off's name before its launch: the engine answers it.
                launched()
                code, out = held(arguments)
                return SimpleNamespace(returncode=code, stdout=out, stderr="")
            if unstarted and "up" in arguments and arguments[-1] == unstarted:
                for (kind, item), label in (appears or {}).items():
                    held.add(kind, item, label)
                raise FileNotFoundError("program not found on PATH: docker")
            if stopped and "up" in arguments and arguments[-1] == stopped:
                for (kind, item), label in (appears or {}).items():
                    held.add(kind, item, label)
                run_save.STOPS[0].arrive(signal.SIGTERM)
            launched()
            make(arguments)
            self.commands.append(arguments)
            if survives and arguments[:1] == ["run"] and survives in arguments:
                held.add("container", survives, arguments[arguments.index("--label") + 1], running=True)
                return SimpleNamespace(returncode=125, stdout="", stderr="")
            if held.slot_command(arguments):
                code, out = held(arguments)
                return SimpleNamespace(returncode=code, stdout=out, stderr="")
            if arguments[:1] == ["info"]:
                return SimpleNamespace(returncode=1 if refused(arguments) else 0, stdout=f"{10**12}\n", stderr="")
            failing = refused(arguments)
            if not failing and entrypoint(arguments) == "chown":
                owners[volume_of(arguments)] = arguments[-2]
            if not failing and entrypoint(arguments) == "stat":
                made_by(held, arguments, root / "runs", failing, lazy)
                read = owners.get(volume_of(arguments))
                return SimpleNamespace(returncode=0, stdout=f"{read}\n" if read else "", stderr="")
            made_by(held, arguments, root / "runs", failing, lazy)
            if "up" in arguments:
                for (kind, item), label in (appears or {}).items():
                    held.add(kind, item, label)
            return SimpleNamespace(returncode=1 if failing else 0, stdout="", stderr="")

        def engine(words: list[str]) -> tuple[int, str]:
            asked.append(words)
            if words[:2] == ["image", "inspect"] and "{{.Id}}" in words:
                return (1, "") if words[-1] in absent_images else (0, "sha256:" + "e" * 64 + "\n")
            return held(words)

        everything = [
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "recorded_state", lambda _: ("a" * 40, "b" * 64), create=True),
            mock.patch.object(run_registry, "local_docker", lambda _: engine),
            # The run's scratch folders under the test's own root: a folder that a run keeps (rule M4.1(d)) is no other test's.
            mock.patch.object(tempfile, "tempdir", str(root)),
            mock.patch.object(module, "run_command", command, create=True),
            mock.patch.object(import_runner("catalog_proof"), "run_command", command),
            # The gate runs the engine steps, the one-offs and the tag command itself (``proven_gate.engine``, ``proven_gate.one_off``,
            # ``proven_gate.tag_run``). Round 18: it creates each one-off, starts it, reads its state and removes it; the stand-in engine gives the
            # one-off's command to ``command`` as a ``run --rm``, and a start that exit 125 refused leaves a container that was only created.
            mock.patch.object(proven_gate, "run_command", OneOffEngine.wrapping(command, document=only_created_after_125)),
            # No command of a case may reach the real launcher.
            mock.patch("scripts.process.subprocess.Popen", side_effect=AssertionError("a command reached the real launcher")),
            mock.patch("sys.argv", ["runner", *argv]),
            *patches(module, root),
        ]
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for patch in everything:
                stack.enter_context(patch)
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        self.run_folder = folder
        record = json.loads((folder / "record.json").read_text())
        entries = run_registry.Registry.load(folder / "registry.jsonl")
        self.assertEqual(0 if outcome == "pass" else 1, code, [item["case"] for item in record["observations"] if not item["passed"]])
        self.assertEqual([], unregistered, record)
        # Owner decision B: a run removes no image tag, so each tag that a build made stays and no command removes one.
        self.assertEqual([], [words for words in asked if words[:2] == ["image", "rm"] or "rmi" in words], "a command removed an image tag")
        self.assertEqual(
            sorted(entry.name for entry in entries.entries("image") if entries.owns(entry)), sorted(name for kind, name in held.held if kind == "image")
        )
        # Rules M4.1(d) and M4.2: the run's folders and volumes go only after every registered container reads absent; one under a registered name that stays
        # keeps them, and no removal of a volume is sent.
        stays = any(("container", entry.name) in held.held for entry in entries.entries("container"))
        kept = {entry.name for entry in entries.entries("volume") if stays and entries.owns(entry)}
        if stays:
            self.assertEqual([], [words for words in asked if words[:2] == ["volume", "rm"]])
        inspected = {words[-1] for words in asked if words[1:2] == ["inspect"]}
        removable = {entry.name for entry in entries.entries(*run_registry.REMOVED_DOCKER_KINDS) if entries.owns(entry)} - kept
        self.assertEqual(removable, (inspected & set(owned(entries))) - kept)
        not_the_runs = {key: dict([label.split("=", 1)]) for key, label in {**(there or {}), **(appears or {})}.items()}
        remaining = {key: labels for key, labels in held.held.items() if key[0] != "image" and not (key[0] == "volume" and key[1] in kept)}
        self.assertEqual(not_the_runs, remaining, "what the stand-in engine holds after the run, but the kept volumes and image tags")
        self.assertEqual([], [words for words in asked if words[0] in ("rm", "stop") and words[-1] in {item for _, item in not_the_runs}])
        made = [entry.name for entry in entries.entries("folder") if entries.owns(entry)]
        self.assertEqual(made if stays else [], [entry.name for entry in entries.entries("folder") if Path(entry.name).exists()])
        if built:
            self.assertIn(f"{run_registry.RUN_LABEL}={entries.run}", [entry.label for entry in entries.entries("image")])
        else:
            self.assertEqual([], entries.entries("image"))
        self.assertTrue(all(entries.run in entry.name for entry in entries.entries()))
        names = {path.name for path in folder.iterdir()}
        self.assertEqual({"record.json", "retention.json", "log.txt", f"{name}.py.txt", "registry.jsonl", "journal.jsonl"}, names)
        failures = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual((outcome, cleanup or record["cleanup"]), (record["outcome"], record["cleanup"]), failures)
        return record, entries, failures

    def catalog_patches(self, module: Any, _: Path) -> list[Any]:
        return [mock.patch.object(module, "free_port", lambda taken: 15750 + len(taken)), owners_given()]

    def retention_patches(self, module: Any, root: Path) -> list[Any]:
        stack = import_runner("retention_stack")
        return [
            mock.patch.object(module.proof, "ROOT", root),
            mock.patch.object(stack, "free_ports", lambda count: [49000 + number for number in range(count)]),
            owners_given(),
        ]

    def admitted(self, record: Any, *_: Any) -> bool:
        run_data.state_of(record).admitted = True
        return True

    def decoder_patches(self, module: Any, _: Path) -> list[Any]:
        return [
            mock.patch.object(module, "fill_cache", lambda *_: {}),
            mock.patch.object(module, "free_port", lambda taken: 53000 + len(taken)),
            mock.patch.object(run_data, "admit", self.admitted),
            owners_given(),
        ]

    def clinical_patches(self, module: Any, root: Path) -> list[Any]:
        # The folder that the run mounts at /data: readable by others, as the run's own copy is (test_local_secrets proves the copy).
        tables = root / "tables"
        tables.mkdir(mode=0o755)
        tables.chmod(0o755)
        # The two tables that the setup check expects there, each readable by others.
        for name in ("clinical_data.csv", "lab_data.csv"):
            (tables / name).write_text("caseid\r\n")
            (tables / name).chmod(0o644)
        source = SimpleNamespace(verified=True, folder=tables, scope="development")
        return [
            mock.patch.object(module, "Source", lambda *_: source),
            mock.patch.object(module, "free_port", lambda taken: 54000 + len(taken)),
            mock.patch.object(run_data, "admit", self.admitted),
            mock.patch.dict("os.environ", {"BRONZE_DATA_DIR": str(root), "BRONZE_SCOPE": "development"}),
            owners_given(),
        ]

    def labels_patches(self, module: Any, _: Path) -> list[Any]:
        return [mock.patch.object(module, "free_port", lambda taken: 62000 + len(taken)), owners_given()]

    def reconcile_patches(self, module: Any, _: Path) -> list[Any]:
        # The pinned inputs are stood in: the case is about the names, the registry and the first service. The data cache is one in a new folder.
        isolated(self)
        return [
            mock.patch.object(module, "free_port", lambda taken: 64000 + len(taken)),
            mock.patch.object(module, "resolve_pinned_mounts", lambda *_: None),
            mock.patch.object(module, "preflight", lambda *_: {}),
            owners_given(),
        ]

    def local_runs(self) -> list[tuple[str, Callable[[Any, Path], list[Any]], tuple[str, ...], str]]:
        return [
            ("catalog_proof", self.catalog_patches, (), "first start"),
            ("snapshot_retention", self.retention_patches, (), "first start"),
            ("bronze_decode", self.decoder_patches, ("--landed-cache", "/nonexistent"), "services"),
            ("bronze_clinical_lab", self.clinical_patches, (), "first start"),
            ("silver_labels", self.labels_patches, (), "first start"),
            ("silver_reconcile", self.reconcile_patches, (), "first start"),
        ]

    def failed_start(self, name: str, patches: Callable[[Any, Path], list[Any]], argv: tuple[str, ...], case: str) -> None:
        """A first start whose PostgreSQL ``up`` fails: what that ``up`` made is proved and removed, and what the run never asked to make stays
        unresolved."""
        _, entries, failures = self.drive(name, patches, argv, cleanup=run_minimal.LEFT)
        kinds = {entry.kind for entry in entries.unresolved()}
        self.assertEqual([case], [item for item in failures if item not in (*run_minimal.UNRESOLVED.values(), run_minimal.READ_BACK)])
        self.assertEqual({run_minimal.UNRESOLVED[kind] for kind in kinds}, set(failures) & set(run_minimal.UNRESOLVED.values()))
        self.assertIn("volume", kinds)
        self.assertIn(f"{self.project(name)}_postgres_data", owned(entries))

    def project(self, name: str) -> str:
        if name == "catalog_proof":
            return str(import_runner("catalog_proof").local_project(RUN))
        return str(import_runner("retention_stack" if name == "snapshot_retention" else name).project_of(RUN))

    def last_service(self, name: str) -> tuple[tuple[str, str], str]:
        """The container of the last service that the runner starts, with the label that its project gives it."""
        service = "trino" if name in ("catalog_proof", "snapshot_retention") else "nessie"
        return ("container", f"{self.project(name)}-{service}-1"), f"{run_registry.COMPOSE_LABEL}={self.project(name)}"

    @unittest.skipUnless(present("catalog_proof"), SKIPPED)
    def test_the_local_catalog_proof(self) -> None:
        self.failed_start("catalog_proof", self.catalog_patches, (), "first start")

    @unittest.skipUnless(present("bronze_decode"), SKIPPED)
    def test_the_decoder_refuses_its_setup_when_the_replay_image_is_not_on_this_machine(self) -> None:
        """Fix round 7 item 12: the replay image of the decoder's one-offs was never looked for, so each of its one-offs exited 125 on a machine without it.
        The setup reads it and refuses before anything is built, made or started."""
        replay = "surgical-risk-replay:1.7.2"
        _, entries, failures = self.drive(
            "bronze_decode", self.decoder_patches, ("--landed-cache", "/nonexistent"), cleanup=None, built=False, absent_images=(replay,)
        )
        self.assertEqual([IMAGES_CASE], failures)
        self.assertEqual([], [words for words in self.commands if words[:1] in (["build"], ["run"], ["volume"]) or "up" in words])
        self.assertEqual([], entries.entries())

    @unittest.skipUnless(present("snapshot_retention"), SKIPPED)
    def test_the_local_snapshot_retention(self) -> None:
        self.failed_start("snapshot_retention", self.retention_patches, (), "first start")

    @unittest.skipUnless(present("bronze_decode"), SKIPPED)
    def test_the_local_bronze_decoder(self) -> None:
        self.failed_start("bronze_decode", self.decoder_patches, ("--landed-cache", "/nonexistent"), "services")

    @unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
    def test_the_local_clinical_and_laboratory_run(self) -> None:
        self.failed_start("bronze_clinical_lab", self.clinical_patches, (), "first start")

    @unittest.skipUnless(present("silver_labels"), SKIPPED)
    def test_the_local_silver_labels_run(self) -> None:
        self.failed_start("silver_labels", self.labels_patches, (), "first start")

    @unittest.skipUnless(present("silver_reconcile"), SKIPPED)
    def test_the_local_reconciliation_run(self) -> None:
        self.failed_start("silver_reconcile", self.reconcile_patches, (), "first start")

    def test_the_secret_files_are_given_to_their_owners_by_one_registered_container_before_any_service_starts(self) -> None:
        for name, patches, argv, _ in self.local_runs():
            if not present(name):
                continue
            with self.subTest(runner=name):
                _, entries, _ = self.drive(name, patches, argv, cleanup=run_minimal.LEFT)
                secrets_container = f"{self.project(name)}-secrets"
                position = [number for number, words in enumerate(self.commands) if words[:1] == ["run"] and secrets_container in words]
                started = [number for number, words in enumerate(self.commands) if "up" in words]
                self.assertEqual(1, len(position), "one container gives the files")
                self.assertTrue(started and position[0] < started[0], "the files are given before the first service starts")
                words = self.commands[position[0]]
                self.assertEqual(["--user", "0:0", "--entrypoint", "sh"], words[words.index("--user") : words.index("--user") + 4])
                self.assertIn(local_secrets.GIVE_SCRIPT, words)
                self.assertEqual([secrets_container], [entry.name for entry in entries.entries("container") if entry.name == secrets_container])

    def test_a_one_off_that_the_engine_left_running_after_an_exit_of_its_own_is_removed_by_its_name_and_label(self) -> None:
        # Exit 125: the engine made the container and the client says nothing of it. Its launch was marked before it ran, so the teardown proves it by its
        # exact name and label and removes it before the folders that it mounts; ``drive`` checks that the engine holds nothing of the run's after it.
        for name, patches, argv, _ in self.local_runs():
            if not present(name):
                continue
            roles = ("chown", "secrets") if name in CHOWN_RUNNERS else ("secrets",)
            for role in roles:
                with self.subTest(runner=name, role=role):
                    survivor = f"{self.project(name)}-{role}"
                    _, entries, failures = self.drive(name, patches, argv, cleanup=None, survives=survivor)
                    (entry,) = [entry for entry in entries.entries("container") if entry.name == survivor]
                    self.assertTrue(entries.owns(entry))
                    self.assertEqual([], [case for case in failures if case.startswith("unsettled")])

    def test_a_volume_owner_that_its_one_off_did_not_give_fails_the_setup_before_the_secret_files_and_the_first_service(self) -> None:
        # The result of the chown one-off is a result like any other: an exit of its own (1), the engine's refusal (125) or no answer is no owner given.
        for name, patches, argv, _ in self.local_runs():
            if name not in CHOWN_RUNNERS or not present(name):
                continue
            chown = f"{self.project(name)}-chown"
            for label, fault in (
                ("an exit of its own", {"refused": lambda words, chown=chown: (words[:1] == ["run"] and chown in words) or "up" in words}),
                ("125", {"survives": chown}),
            ):
                with self.subTest(runner=name, chown=label):
                    _, _, failures = self.drive(name, patches, argv, cleanup=None, **fault)
                    self.assertIn(VOLUME_OWNER, failures)
                    self.assertEqual([], [words for words in self.commands if "up" in words or f"{self.project(name)}-secrets" in words])

    def test_a_resource_of_the_run_s_names_that_is_there_before_the_start_refuses_the_run_and_nothing_is_removed(self) -> None:
        for name, patches, argv, _ in self.local_runs():
            if not present(name):
                continue
            with self.subTest(runner=name):
                key, label = self.last_service(name)
                _, entries, failures = self.drive(name, patches, argv, built=False, there={key: label})
                self.assertEqual([run_minimal.NAMES_CASE], failures)
                self.assertEqual([], entries.entries(*run_registry.DOCKER_KINDS))
                sent = [words for words in self.commands if words[:1] in (["build"], ["run"]) or words[:2] == ["volume", "create"] or "up" in words]
                self.assertEqual([], sent, "a command that creates was sent after the refusal")

    def test_a_container_that_no_sent_command_could_have_made_is_never_claimed(self) -> None:
        # The container of the last service is there from PostgreSQL's ``up`` on, which fails: no command that could make it was sent.
        for name, patches, argv, _ in self.local_runs():
            if not present(name):
                continue
            with self.subTest(runner=name):
                key, label = self.last_service(name)
                _, entries, _ = self.drive(name, patches, argv, cleanup=run_minimal.LEFT, appears={key: label})
                (entry,) = [entry for entry in entries.entries("container") if entry.name == key[1]]
                self.assertFalse(entries.owns(entry))
                self.assertIn(entry, entries.unresolved())

    def test_a_service_whose_up_never_started_claims_nothing_that_appears_under_its_name(self) -> None:
        # A container of the run's names and label, left by an earlier launch, appears after the clean-start check. The ``up`` that could make it never starts.
        for name, patches, argv, _ in self.local_runs():
            if name == "snapshot_retention" or not present(name):
                continue
            for service in self.services_started(name):
                with self.subTest(runner=name, service=service):
                    project = self.project(name)
                    key, label = ("container", f"{project}-{service}-1"), f"{run_registry.COMPOSE_LABEL}={project}"

                    def started(module: Any, root: Path, patches: Callable[[Any, Path], list[Any]] = patches) -> list[Any]:
                        return [*patches(module, root), mock.patch.object(NessieClient, "initialise", lambda *_: True)]

                    # The decoder's run is blocked when a required step raises; the others record the start as failed.
                    outcome = "blocked: a required step could not run" if name == "bronze_decode" else "fail"
                    _, entries, _ = self.drive(
                        name, started, argv, refused=lambda _: False, cleanup=run_minimal.LEFT, appears={key: label}, unstarted=service, outcome=outcome
                    )
                    (entry,) = [entry for entry in entries.entries("container") if entry.name == key[1]]
                    self.assertFalse(entries.owns(entry))
                    self.assertIn(entry, entries.unresolved())

    def services_started(self, name: str) -> tuple[str, ...]:
        return ("postgres", "nessie", "trino") if name == "catalog_proof" else ("postgres", "nessie")

    def test_a_service_whose_up_the_stop_refused_claims_nothing_that_appears_under_its_name(self) -> None:
        # A container of the run's names and label, left by an earlier launch, appears after the clean-start check. A stop comes while the program of the
        # ``up`` that could make it is found, so the stop controller refuses to start it: that ``up`` was never sent.
        for name, patches, argv, _ in self.local_runs():
            if name == "snapshot_retention" or not present(name):
                continue
            for service in self.services_started(name):
                with self.subTest(runner=name, service=service):
                    project = self.project(name)
                    key, label = ("container", f"{project}-{service}-1"), f"{run_registry.COMPOSE_LABEL}={project}"

                    def started(module: Any, root: Path, patches: Callable[[Any, Path], list[Any]] = patches) -> list[Any]:
                        return [*patches(module, root), mock.patch.object(NessieClient, "initialise", lambda *_: True)]

                    _, entries, _ = self.drive(
                        name,
                        started,
                        argv,
                        refused=lambda _: False,
                        cleanup=run_minimal.LEFT,
                        appears={key: label},
                        stopped=service,
                        outcome="blocked: interrupted",
                    )
                    (entry,) = [entry for entry in entries.entries("container") if entry.name == key[1]]
                    self.assertFalse(entries.owns(entry))
                    self.assertIn(entry, entries.unresolved())

    def test_no_evidence_file_of_the_silver_runs_names_a_fixture_case_or_says_how_many_a_set_holds(self) -> None:
        # The record can hold only text of the runner's source, and the folder holds a copy of that source: a number or a count in either is evidence.
        for name, patches, argv, _ in self.local_runs():
            if name not in ("silver_labels", "silver_reconcile") or not present(name):
                continue
            with self.subTest(runner=name):
                self.drive(name, patches, argv, cleanup=run_minimal.LEFT)
                evidence = {path.name: path.read_text() for path in self.run_folder.iterdir() if path.name != run_registry.REGISTRY_FILE}
                self.assertIn(f"{name}.py.txt", evidence)
                for file, text in sorted(evidence.items()):
                    plain = re.sub(r"(?<=[0-9])_(?=[0-9])", "", text)
                    named = [number for number in sorted(fixture_numbers(name)) if re.search(rf"(?<![0-9A-Fa-f])0*{number}(?![0-9A-Fa-f])", plain)]
                    self.assertEqual(([], []), (named, FIXTURE_COUNT.findall(text)), file)
                if name == "silver_reconcile":
                    for file in ("record.json", f"{name}.py.txt"):
                        self.assertEqual([], held_out_sizes(saved_texts(file, evidence[file])), file)

    def one_offs(self) -> list[tuple[str, str, Callable[..., object]]]:
        """Each way in which a local runner's cases send a one-off of a Spark service, called with the arguments of the runner's ``run_cases``."""

        def retention(*args: Any) -> Any:
            module = import_runner("snapshot_retention")
            return module.Retention(args[1], args[0].record, args[0].registry)

        return [
            ("catalog_proof", "a job", lambda *args: args[0].stack.job(["--rows", "1"])),
            ("catalog_proof", "a read of a branch", lambda *args: args[0].stack.read_branch("proof", 1, "a" * 64)),
            ("snapshot_retention", "a job", lambda *args: args[1].stack.job(["--rows", "1"])),
            ("snapshot_retention", "a script", lambda *args: retention(*args).python_job("pass")),
            ("snapshot_retention", "a maintenance run", lambda *args: retention(*args).maintenance("tables")),
            ("bronze_decode", "a job", lambda *args: args[0].job(["--help"])),
        ]

    def test_what_only_a_spark_one_off_of_the_cases_makes_is_proved_after_them_and_removed(self) -> None:
        # The ends of the volume names: the catalog proof's project name holds "spark" itself.
        lazy = ("_spark_maintenance_scratch", "_workload_access_maintenance", "_spark_bronze_scratch", "_workload_access_bronze")
        for name, way, send in self.one_offs():
            if not present(name):
                continue
            for sends in (True, False):
                with self.subTest(runner=name, way=way, sends=sends):
                    runs: list[Path] = []
                    made: dict[tuple[str, str], str] = {}

                    def cases(*args: Any, runs: list[Path] = runs, made: Any = made, send: Any = send, sends: bool = sends) -> None:
                        """The cases stood in: a Spark one-off, when ``sends``, and then the volumes that no ``up`` made are there."""
                        if sends:
                            send(*args)
                        (path,) = runs[0].glob(f"*/{run_registry.REGISTRY_FILE}")
                        for line in run_registry.read_lines(path):
                            if line["event"] == "add" and line["kind"] == "volume" and any(word in line["name"] for word in lazy):
                                self.held.add("volume", line["name"], line["label"])
                                made["volume", line["name"]] = line["label"]

                    patches, argv = next((patches, argv) for item, patches, argv, _ in self.local_runs() if item == name)

                    def with_cases(
                        module: Any, root: Path, patches: Callable[[Any, Path], list[Any]] = patches, cases: Any = cases, runs: list[Path] = runs
                    ) -> list[Any]:
                        runs.append(root / "runs")
                        stood_in = [mock.patch.object(module, "run_cases", cases), mock.patch.object(NessieClient, "initialise", lambda *_: True)]
                        return [*patches(module, root), *stood_in]

                    if sends:
                        _, entries, failures = self.drive(name, with_cases, argv, refused=lambda _: False, outcome="pass", lazy=lazy)
                        self.assertTrue(made)
                        self.assertEqual(([], []), (failures, [entry.name for entry in entries.unresolved()]))
                    else:
                        # With no one-off sent, nothing could have made these volumes: they are left, and the cleanup is not clean. ``drive`` takes
                        # the same mapping that the cases fill, and reads it after the run.
                        _, entries, _ = self.drive(name, with_cases, argv, refused=lambda _: False, lazy=lazy, cleanup=run_minimal.LEFT, appears=made)
                        self.assertTrue(made)
                        self.assertTrue(all(not entries.owns(entry) for entry in entries.entries("volume") if ("volume", entry.name) in made))

    def test_the_memory_that_a_failed_docker_info_printed_starts_nothing(self) -> None:
        # The decoder says that a required step could not run; the clinical run fails its preflight.
        checks = {
            "bronze_decode": ("a required step", f"blocked: {run_minimal.BLOCKED_STEP}"),
            "bronze_clinical_lab": ("preflight", "fail"),
        }
        for name, patches, argv, _ in self.local_runs():
            if name not in checks or not present(name):
                continue
            with self.subTest(runner=name):
                case, outcome = checks[name]
                _, _, failures = self.drive(name, patches, argv, refused=lambda arguments: arguments[:1] == ["info"], built=False, outcome=outcome)
                self.assertEqual([case], failures)
                self.assertEqual([["info", "--format", "{{.MemTotal}}"]], self.commands)

    def test_a_refused_volume_create_is_followed_by_no_command_that_names_the_volume(self) -> None:
        for name, patches, argv, _ in self.local_runs():
            if not present(name):
                continue
            with self.subTest(runner=name):
                # The volume's create failed and no ``up`` ran, so nothing of the project is proved: each of its entries is unresolved, and nothing of it
                # is removed.
                refusing = functools.partial(self.drive, name, patches, argv, refused=lambda arguments: arguments[:2] == ["volume", "create"])
                _, entries, failures = refusing(cleanup=run_minimal.LEFT)
                self.assertEqual({run_minimal.UNRESOLVED[entry.kind] for entry in entries.unresolved()}, set(failures) & set(run_minimal.UNRESOLVED.values()))
                self.assertIn(run_minimal.UNRESOLVED["volume"], failures)
                created = [words for words in self.commands if words[:2] == ["volume", "create"]]
                self.assertEqual(1, len(created))
                volume = created[0][-1]
                self.assertEqual([], [words for words in self.commands if any(word.startswith(f"{volume}:") for word in words)])
                self.assertEqual([], [words for words in self.commands if "up" in words])


# The properties of the retention run's table after its planted cases: each flag that a case set is false again.
SAFE_PROPERTIES = {"format-version": "2", "gc.enabled": "false", "write.metadata.delete-after-commit.enabled": "false"}


def flag_reply(module: Any, properties: dict[str, str], code: int = 0) -> tuple[int, str, str]:
    """What the retention runner's property script (``FLAG_SCRIPT``) prints for a table with ``properties``, run over a stand-in Spark session."""
    java = SimpleNamespace(keySet=lambda: list(properties), get=properties.get)
    table = SimpleNamespace(properties=lambda: java)
    util = SimpleNamespace(loadIcebergTable=lambda *_: table)
    session = SimpleNamespace(
        _jvm=SimpleNamespace(org=SimpleNamespace(apache=SimpleNamespace(iceberg=SimpleNamespace(spark=SimpleNamespace(Spark3Util=util))))),
        _jsparkSession=None,
        stop=lambda: None,
    )
    printed: list[str] = []
    with (
        tempfile.TemporaryDirectory(prefix="flag_script_") as folder,
        mock.patch.dict(sys.modules, {"spark.session": SimpleNamespace(build_session=lambda *_: session)}),
    ):
        script = Path(folder) / "flag.py"
        script.write_text(module.FLAG_SCRIPT)
        runpy.run_path(str(script), init_globals={"print": lambda *parts: printed.append(" ".join(str(part) for part in parts))})
    return code, "".join(f"{line}\n" for line in printed), ""


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class TableProperties(unittest.TestCase):
    """The table's properties are read only from a script that exited 0, and are compared whole, every name and value."""

    def properties_case(
        self, code: int, before: dict[str, str] = SAFE_PROPERTIES, after: dict[str, str] = SAFE_PROPERTIES, edit: Callable[[str], str] | None = None
    ) -> Any:
        """The property check over the real property script's replies for ``before`` and ``after``; ``edit`` changes the text of the reply after. As
        Iceberg 1.12.0 loads a table, each read also holds the catalog's commit (``COMMIT_PROPERTY``): main's hash at that read, which the compaction (the
        fifth maintenance job) moves."""
        module = import_runner("snapshot_retention")
        before = {**before, module.COMMIT_PROPERTY: "a" * 64}
        after = {**after, module.COMMIT_PROPERTY: "b" * 64}
        record = minimal(module, "snapshot_retention")
        retention = mock.MagicMock()
        retention.record, retention.run_a, retention.run_b = record, "a", "b"
        retention.folders = {"a": Path("a"), "b": Path("b")}
        retention.nessie.request.return_value = {"references": [], "hasMore": False}
        retention.folder_record.return_value = {"tables": [{"snapshot_id": 1, "metadata_location": "file:/warehouse/m"}]}
        retention.file_set.return_value = set()
        retention.snapshots_on_main.return_value = []
        head = ["a" * 64]

        def maintenance(*_: Any) -> tuple[int, dict[str, Any], tuple[str, str]]:
            if retention.maintenance.call_count == 5:
                head[0] = "b" * 64
            return 0, {}, ("", "")

        retention.maintenance.side_effect = maintenance
        retention.references.return_value = {"run-a": "1", "run-b": "2"}
        retention.trino_at.return_value = ([], 1, False)
        retention.file_exists.return_value = True
        retention.trunk_hash.side_effect = lambda: head[0]
        retention.properties_at_main.side_effect = lambda: module.Retention.properties_at_main(retention)
        replies = [flag_reply(module, before, code), flag_reply(module, after, code)]
        if edit is not None:
            replies[1] = (replies[1][0], edit(replies[1][1]), replies[1][2])
        retention.python_job.side_effect = lambda script, *_: replies.pop(0) if script == module.FLAG_SCRIPT else (0, "", "")
        module.Retention.maintenance_cases(retention)
        return next(item for item in record.observations if item.case == "the table's properties")

    def test_a_property_whose_value_changed_or_that_came_or_went_fails(self) -> None:
        """Fix round 6 item 6 and rule S5: only the names and gc.enabled were compared, so a metadata-deletion flag turned on by the job passed."""
        flipped = {**SAFE_PROPERTIES, "write.metadata.delete-after-commit.enabled": "true"}
        for label, before, after in (
            ("the metadata-deletion flag turned on", SAFE_PROPERTIES, flipped),
            ("another value of a property", SAFE_PROPERTIES, {**SAFE_PROPERTIES, "format-version": "3"}),
            ("a property added", SAFE_PROPERTIES, {**SAFE_PROPERTIES, "history.expire.max-snapshot-age-ms": "1"}),
            ("a property gone", SAFE_PROPERTIES, {k: v for k, v in SAFE_PROPERTIES.items() if k != "format-version"}),
            ("the flag on before and after", flipped, flipped),
        ):
            with self.subTest(properties=label):
                self.assertFalse(self.properties_case(0, before, after).passed)

    def test_each_property_changed_or_gone_fails(self) -> None:
        """Rule S6: one plant for each element of the expected set, every property of the table read before the compaction."""
        for name, value in SAFE_PROPERTIES.items():
            for label, after in (("changed", {**SAFE_PROPERTIES, name: value + "x"}), ("gone", {k: v for k, v in SAFE_PROPERTIES.items() if k != name})):
                with self.subTest(property=name, plant=label):
                    self.assertFalse(self.properties_case(0, SAFE_PROPERTIES, after).passed)

    def test_a_reply_with_a_property_twice_or_a_line_that_is_not_whole_fails(self) -> None:
        """Fix round 7 item 3 and rule S7: a reply that named gc.enabled twice was read as its last value, and a count line with no newline (a cut reply)
        was read as whole."""
        twice = '"gc.enabled": "true", "gc.enabled": "false"'
        for label, edit in (
            ("gc.enabled twice, the last false", lambda text: text.replace('"gc.enabled": "false"', twice)),
            ("the count line without its newline", lambda text: text.removesuffix("\n")),
            ("the properties line twice", lambda text: text.split("\n")[0] + "\n" + text),
            ("the count line twice", lambda text: text + text.split("\n")[1] + "\n"),
            ("a count line with a sign", lambda text: re.sub(r"PROPERTY_COUNT ([0-9]+)", r"PROPERTY_COUNT +\1", text)),
        ):
            with self.subTest(reply=label):
                self.assertFalse(self.properties_case(0, edit=edit).passed)

    def test_the_properties_that_a_failed_script_printed_do_not_pass(self) -> None:
        self.assertTrue(self.properties_case(0).passed)
        failed_read = self.properties_case(1)
        self.assertEqual((False, False), (failed_read.passed, failed_read.values["flags"]["properties read"]))


def snapshot_reply(module: Any, identifiers: list[int]) -> tuple[int, str, str]:
    """What the retention runner's snapshot script (``SNAPSHOT_SCRIPT``) prints for a table whose snapshots are ``identifiers``, run over a stand-in Spark
    session."""
    rows = [(identifier,) for identifier in identifiers]
    frame = SimpleNamespace(select=lambda *_: SimpleNamespace(collect=lambda: rows))
    session = SimpleNamespace(table=lambda _: frame, stop=lambda: None)
    printed: list[str] = []
    with (
        tempfile.TemporaryDirectory(prefix="snapshot_script_") as folder,
        mock.patch.dict(sys.modules, {"spark.session": SimpleNamespace(build_session=lambda *_: session)}),
    ):
        script = Path(folder) / "snapshots.py"
        script.write_text(module.SNAPSHOT_SCRIPT)
        runpy.run_path(str(script), init_globals={"print": lambda *parts: printed.append(" ".join(str(part) for part in parts))})
    return 0, "".join(f"{line}\n" for line in printed), ""


class AnsweringTrino(TrinoClient):
    """The real Trino client over a wire whose one reply to a statement is the page ``answer(statement)``, as JSON text."""

    def __init__(self, answer: Callable[[str], str]) -> None:
        super().__init__("http://127.0.0.1:8080")
        self.answer = answer

    def send(self, method: str, target: str, payload: bytes | None, headers: dict[str, str], timeout_seconds: float) -> tuple[int, bytes]:
        return 200, self.answer((payload or b"").decode()).encode()


def refusal_page(name: str, message: str) -> str:
    return json.dumps({"id": "q1", "stats": {"state": "FAILED"}, "error": {"errorName": name, "message": message}})


def rows_page(text: str) -> str:
    """A last page whose rows are ``text`` as Trino writes them: a number is read by the client as the JSON text holds it, so 10.0 stays a float."""
    return '{"id": "q1", "stats": {"state": "FINISHED"}, "data": ' + text + "}"


# The error that Trino 484 gives for an Iceberg table whose metadata file is not there: ``IcebergExceptions.translateMetadataException`` names
# ICEBERG_MISSING_METADATA with this message and the table's ``SchemaTableName`` (schema.table).
MISSING_METADATA = ("ICEBERG_MISSING_METADATA", "Metadata not found in metadata location for table catalog_proof.numbers")


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class SnapshotReadsExact(unittest.TestCase):
    """Fix round 7 items 6, 8 and 10 (rule S7): the snapshots of main before the compaction are exactly the four that the writes made, Trino's refusal of the
    damaged tag is the error of a missing metadata file by its name and text, and the rows that Trino reads are whole numbers."""

    KNOWN = {10: 11, 20: 22, 30: 33, 40: 44}

    def prepared(self, listed: list[int]) -> bool:
        """``prepare_maintenance`` over writes that report the snapshots ``KNOWN``, and the real snapshot script's reply for a table holding ``listed``."""
        module = import_runner("snapshot_retention")
        retention = module.Retention.__new__(module.Retention)
        retention.snapshots = {rows: self.KNOWN[rows] for rows in module.ROW_COUNTS[:2]}

        def write(rows: int) -> tuple[str, dict[str, Any]]:
            retention.snapshots[rows] = self.KNOWN[rows]
            return "h", {"snapshot_id": self.KNOWN[rows]}

        retention.write = write
        retention.python_job = lambda script, *_: snapshot_reply(module, listed) if script == module.SNAPSHOT_SCRIPT else (1, "", "")
        return bool(module.Retention.prepare_maintenance(retention))

    def test_the_snapshots_of_the_four_writes_pass(self) -> None:
        self.assertTrue(self.prepared(sorted(self.KNOWN.values())))

    def test_main_whose_snapshots_are_not_exactly_those_of_the_writes_fails(self) -> None:
        """One plant for each snapshot of the writes: replaced by another, gone or listed twice; and one snapshot that no write made."""
        known = sorted(self.KNOWN.values())
        for identifier in known:
            others = [value for value in known if value != identifier]
            for label, listed in (("replaced by another", [*others, 99]), ("gone", others), ("twice", [*known, identifier])):
                with self.subTest(snapshot=identifier, plant=label):
                    self.assertFalse(self.prepared(listed))
        with self.subTest(plant="a fifth snapshot"):
            self.assertFalse(self.prepared([*known, 55]))

    def refuses(self, page: str) -> bool:
        module = import_runner("snapshot_retention")
        retention = module.Retention.__new__(module.Retention)
        retention.stack = SimpleNamespace(pin_trino=lambda *_: 1.0)
        retention.env = SimpleNamespace(pin_file=Path("pin"))
        retention.trino = AnsweringTrino(lambda _: page)
        return bool(retention.trino_refuses("run-a"))

    def test_trino_refuses_the_damaged_tag_only_with_the_error_of_its_missing_metadata_file(self) -> None:
        name, message = MISSING_METADATA
        self.assertTrue(self.refuses(refusal_page(name, message)))
        for label, page in (
            ("a syntax error", refusal_page("SYNTAX_ERROR", "line 1:1: mismatched input")),
            ("the error name with another table", refusal_page(name, message.replace("catalog_proof.numbers", "catalog_proof.other"))),
            ("the error name with another text", refusal_page(name, "Error accessing metadata file for table catalog_proof.numbers")),
            ("an invalid metadata file", refusal_page("ICEBERG_INVALID_METADATA", "Invalid metadata file for table catalog_proof.numbers")),
            ("the text with another name", refusal_page("GENERIC_INTERNAL_ERROR", message)),
            ("an answer", rows_page("[[10, 55]]")),
        ):
            with self.subTest(reply=label):
                self.assertFalse(self.refuses(page))

    def trino_flags(self, number: Callable[[int], str]) -> dict[str, bool]:
        """The Trino row flags of the tagged cases and the live table, over the real ``trino_at`` and Trino client; ``number`` writes each cell's text."""
        module = import_runner("snapshot_retention")
        record = minimal(module, "snapshot_retention")
        retention = mock.MagicMock()
        retention.record, retention.run_a, retention.run_b = record, "a", "b"
        retention.folders = {"a": Path("a"), "b": Path("b")}
        retention.nessie.request.return_value = {"references": [], "hasMore": False}
        retention.folder_record.return_value = {"tables": [{"snapshot_id": 1, "metadata_location": "file:/warehouse/m"}]}
        retention.file_set.return_value = set()
        retention.snapshots_on_main.return_value = []
        retention.maintenance.return_value = (0, {}, ("", ""))
        retention.references.return_value = {"run-a": "1", "run-b": "2"}
        retention.file_exists.return_value = True
        retention.python_job.side_effect = lambda script, *_: flag_reply(module, SAFE_PROPERTIES) if script == module.FLAG_SCRIPT else (0, "", "")
        retention.trunk_hash.return_value = "a" * 64
        retention.properties_at_main.side_effect = lambda: module.Retention.properties_at_main(retention)
        pinned: list[str | None] = []
        written = {"run-a": module.ROW_COUNTS[0], "run-b": module.ROW_COUNTS[1], None: module.ROW_COUNTS[3]}

        def pin_trino(reference: str | None, _: object) -> float:
            pinned.append(reference)
            return 1.0

        retention.stack.pin_trino.side_effect = pin_trino
        retention.env.pin_file = Path("pin")

        def answer(statement: str) -> str:
            rows = written[pinned[-1]]
            cells = [rows, rows * (rows + 1) // 2] if "sum(n)" in statement else [1]
            return rows_page("[[" + ", ".join(number(cell) for cell in cells) + "]]")

        retention.trino = AnsweringTrino(answer)
        retention.trino_at.side_effect = lambda reference: module.Retention.trino_at(retention, reference)
        module.Retention.maintenance_cases(retention)
        flags = {item.case: item.values["flags"] for item in record.observations if isinstance(item, run_minimal.MinimalObservation)}
        return {
            "run A": flags[module.TAGGED_CASES["a"]]["Trino's rows as written"],
            "run B": flags[module.TAGGED_CASES["b"]]["Trino's rows as written"],
            "live": flags["the live table"]["the head write's rows"],
        }

    def test_rows_that_trino_reads_as_whole_numbers_pass_and_as_other_numbers_fail(self) -> None:
        self.assertEqual({"run A": True, "run B": True, "live": True}, self.trino_flags(str))
        for label, number in (("a decimal point", lambda cell: f"{cell}.0"), ("text", lambda cell: json.dumps(str(cell)))):
            with self.subTest(cells=label):
                self.assertEqual({"run A": False, "run B": False, "live": False}, self.trino_flags(number))


# The clinical columns of the row stand-in, and its loaded rows: the case of each clinical fault, the case that one deletes and an other case; the laboratory
# rows that the runner adds (one alone in its group and a pair) and an other row.
CLINICAL_COLUMNS = ["caseid", "age", "preop_cr"]


class RowSpark:
    """The job's ``SparkOps`` over rows held here: each check of the real ``verify_table`` reads counts that are worked out from the rows as the job's Spark
    reads work them out (``exceptAll`` as multisets, the key and group counts, the repeated groups). ``source`` is the loaded table at the pinned hash and
    ``bronze`` the Bronze table on the branch, as tuples in the order of the columns (a laboratory Bronze row ends with its occurrence)."""

    def __init__(self, source: dict[str, list[tuple[Any, ...]]], bronze: dict[str, list[tuple[Any, ...]]]) -> None:
        self.source, self.bronze = source, bronze

    def source_columns(self, kind: str) -> list[tuple[str, str]]:
        raise AssertionError("verify_table reads no source columns")

    def prepare(self) -> None:
        raise AssertionError("verify_table prepares nothing")

    def write(self, kind: str, columns: list[str]) -> None:
        raise AssertionError("verify_table writes nothing")

    def close(self) -> None:
        raise AssertionError("verify_table closes nothing")

    def bronze_columns(self, kind: str, columns: list[str]) -> list[tuple[str, str]]:
        return [(name, "string") for name in columns] + ([(clinical_job.OCCURRENCE_COLUMN, "int")] if kind == "lab" else [])

    def keys_not_null(self, kind: str, columns: list[str]) -> bool:
        key = clinical_job.TABLES[kind][2]
        names = [*columns, clinical_job.OCCURRENCE_COLUMN]
        loaded = [names.index(name) for name in key if name != clinical_job.OCCURRENCE_COLUMN]
        bronze = [names.index(name) for name in key]
        return all(row[i] is not None for row in self.source[kind] for i in loaded) and all(row[i] is not None for row in self.bronze[kind] for i in bronze)

    def source_count(self, kind: str, columns: list[str]) -> int:
        return len(self.source[kind])

    def bronze_count(self, kind: str) -> int:
        return len(self.bronze[kind])

    def expected(self, kind: str) -> list[tuple[Any, ...]]:
        return clinical_job.assign_occurrences(self.source[kind]) if kind == "lab" else list(self.source[kind])

    def difference(self, kind: str, columns: list[str]) -> tuple[int, int]:
        expected, bronze = collections.Counter(self.expected(kind)), collections.Counter(self.bronze[kind])
        return (expected - bronze).total(), (bronze - expected).total()

    def key_unique(self, kind: str) -> bool:
        width = len(clinical_job.TABLES[kind][2])
        keys = collections.Counter((row[:3] + row[4:]) if kind == "lab" else row[:width] for row in self.bronze[kind])
        return all(count == 1 for count in keys.values())

    def groups(self) -> dict[tuple[Any, ...], list[int]]:
        found: dict[tuple[Any, ...], list[int]] = collections.defaultdict(list)
        for row in self.bronze["lab"]:
            found[row[:3]].append(row[4])
        return found

    def occurrence_gaps(self) -> int:
        return sum(min(numbers) != 1 or max(numbers) != len(numbers) for numbers in self.groups().values())

    def repeated_rows(self, limit: int) -> list[clinical_run.Row]:
        sizes = {group: len(numbers) for group, numbers in self.groups().items()}
        return cast(list[clinical_run.Row], [row for row in self.bronze["lab"] if sizes[row[:3]] > 1][: limit + 1])

    def repeated_row_count(self) -> int:
        return len(self.repeated_rows(len(self.bronze["lab"])))


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class ClinicalWholeLines(unittest.TestCase):
    """Fix round 8 item 4 and rule S7: a fixed line was counted in output whose last line was cut, and the rank check took the last of several lines."""

    def test_a_fixed_line_counts_only_in_whole_output(self) -> None:
        module = import_runner("bronze_clinical_lab")
        for output, times, expected in (
            ("edited\n", 1, True),
            ("log\nedited\n", 1, True),
            # Fix round 10 item 1, rule S8: a line after the receipt makes the read unproved.
            ("log\nedited\nmore\n", 1, False),
            ("edited", 1, False),
            ("edited\nedited\n", 1, False),
            ("edited\nedited", 2, False),
            ("edited\nedited\n", 2, True),
        ):
            with self.subTest(output=output, times=times):
                self.assertIs(expected, module.received(output, *["edited"] * times))

    def test_the_rank_check_passes_only_on_its_one_whole_line(self) -> None:
        module = import_runner("bronze_clinical_lab")
        case = "the rank expression in the image"
        for output, passes in (
            ("NUMBERING matched\n", True),
            ("log\nNUMBERING matched\n", True),
            ("NUMBERING matched", False),
            ("NUMBERING differed\nNUMBERING matched\n", False),
            ("NUMBERING matched\nNUMBERING matched\n", False),
            ("NUMBERING matched\nNUMBERING", False),
        ):
            with self.subTest(output=output):
                run = module.Run.__new__(module.Run)
                run.stack = SimpleNamespace(container=lambda *_, output=output, **__: (0, output, "", 1.0))
                run.record = minimal(module, "bronze_clinical_lab")
                run.numbering_in_image()
                self.assertEqual([] if passes else [case], failed(run.record))


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class ClinicalFaultSets(unittest.TestCase):
    """Fix round 7 item 7 and rule S6: a fault passed when the checks it names failed among others, so a fault that broke more than its own checks passed.
    Each fault's expected set is what the real ``verify_table`` reports for its edit, and the fault's check passes only on exactly that set."""

    def loaded(self) -> tuple[dict[str, list[tuple[Any, ...]]], dict[str, list[tuple[Any, ...]]]]:
        module = import_runner("bronze_clinical_lab")
        source = {
            "clinical": [(module.CLINICAL_KEY_CASE, "60", "0.9"), (module.MISSING_CASE, "70", "1.1"), ("2000", "50", "0.8")],
            "lab": [module.SYNTHETIC_SINGLE, *module.SYNTHETIC_PAIR, ("1147", "0", "cr", "1.0")],
        }
        return source, {"clinical": list(source["clinical"]), "lab": clinical_job.assign_occurrences(source["lab"])}

    def edits(self) -> dict[str, Callable[[dict[str, list[tuple[Any, ...]]]], str]]:
        """The edit of each fault's statement (``FAULTS``) on the Bronze rows, or, for the faults of the loaded table, on its content on the branch: each
        returns the loaded table whose content on the branch it changed, or ""."""
        module = import_runner("bronze_clinical_lab")
        case, gone, single, pair = module.CLINICAL_KEY_CASE, module.MISSING_CASE, module.SYNTHETIC_SINGLE[:3], module.SYNTHETIC_PAIR[0][:3]

        def rows(kind: str, change: Callable[[list[tuple[Any, ...]]], list[tuple[Any, ...]]]) -> Callable[[dict[str, list[tuple[Any, ...]]]], str]:
            def edit(bronze: dict[str, list[tuple[Any, ...]]]) -> str:
                bronze[kind] = change(bronze[kind])
                return ""

            return edit

        return {
            "changed_value_clinical": rows("clinical", lambda found: [(r[0], (r[1] or "") + "1", r[2]) if r[0] == case else r for r in found]),
            "dropped_leading_zero": rows("clinical", lambda found: [(r[0], r[1], r[2][1:]) if r[0] == case and r[2].startswith("0.") else r for r in found]),
            "duplicate_key_clinical": rows("clinical", lambda found: found + [r for r in found if r[0] == case]),
            "missing_row_clinical": rows("clinical", lambda found: [r for r in found if r[0] != gone]),
            "changed_value_lab": rows("lab", lambda found: [(*r[:3], r[3] + "0", r[4]) if r[:3] == single else r for r in found]),
            "duplicate_key_lab": rows("lab", lambda found: found + [r for r in found if r[:3] == single]),
            "missing_row_lab": rows("lab", lambda found: [r for r in found if r[:3] != single]),
            "swapped_occurrence": rows("lab", lambda found: [(*r[:4], 3 - r[4]) if r[:3] == pair else r for r in found]),
            "loaded_table_changed": lambda _: "clinical_data",
            "null_key_lab": rows("lab", lambda found: [(None, *r[1:]) if r[:3] == single else r for r in found]),
            "null_key_clinical": rows("clinical", lambda found: [(None, *r[1:]) if r[0] == case else r for r in found]),
            "source_metadata_changed": lambda _: "clinical_data",
        }

    def failed(self, edit: Callable[[dict[str, list[tuple[Any, ...]]]], str]) -> set[str]:
        """The checks that the real ``verify_table`` fails for both tables after ``edit``."""
        source, bronze = self.loaded()
        changed = edit(bronze)
        spark = RowSpark(source, bronze)

        def content(reference: str, table: str) -> clinical_job.TableContent:
            moved = reference == "branch" and table == f"{clinical_job.SOURCE_NAMESPACE}.{changed}"
            return clinical_job.TableContent(f"file:/warehouse/{table}/{'moved' if moved else 'm'}.json", 2 if moved else 1)

        nessie = SimpleNamespace(content=content)
        reports = [
            clinical_run.verify_table(nessie, spark, "branch", "pinned", kind, CLINICAL_COLUMNS if kind == "clinical" else list(clinical_job.LAB_COLUMNS))
            for kind in ("clinical", "lab")
        ]
        return {check["name"] for report in reports for check in report.checks if not check["passed"]}

    def test_the_unchanged_rows_pass_every_check_of_the_real_verify(self) -> None:
        self.assertEqual(set(), self.failed(lambda _: ""))

    def test_each_fault_s_expected_set_is_what_the_real_verify_reports_for_its_edit(self) -> None:
        module = import_runner("bronze_clinical_lab")
        edits = self.edits()
        self.assertEqual(sorted(module.FAULTS), sorted(edits))
        for name, (_, expected) in module.FAULTS.items():
            with self.subTest(fault=name):
                self.assertEqual(sorted(self.failed(edits[name])), sorted(expected))

    def judged(self, name: str, failed: set[str]) -> bool:
        """The runner's check of the fault ``name`` when verify fails exactly ``failed``."""
        module = import_runner("bronze_clinical_lab")
        record = minimal(module, "bronze_clinical_lab")
        run = mock.MagicMock()
        run.record = record
        run.stack.edit.return_value = (0, True)
        run.nessie.reference.return_value = SimpleNamespace(hash="a" * 64)
        checks = [{"name": check, "passed": check not in failed} for check in clinical_run.CHECK_NAMES]
        run.stack.job.return_value = (1, {"passed": False, "tables": {"clinical_cases": {"checks": checks}}}, "", 0.0)
        module.Run.fault(run, name, {"branch": "first"}, "a" * 64, [], set(module.FAULTS[name][1]))
        return next(item.passed for item in record.observations if item.case == module.FAULT_CASES[name])

    def test_a_fault_passes_only_when_exactly_its_checks_fail(self) -> None:
        """One plant for each element of each fault's expected set (that check passed), and each other check failed as well."""
        module = import_runner("bronze_clinical_lab")
        for name, (_, expected) in module.FAULTS.items():
            with self.subTest(fault=name, failed="exactly its checks"):
                self.assertTrue(self.judged(name, set(expected)))
            for check in sorted(expected):
                with self.subTest(fault=name, failed=f"all but {check}"):
                    self.assertFalse(self.judged(name, set(expected) - {check}))
            for check in sorted(set(clinical_run.CHECK_NAMES) - set(expected)):
                with self.subTest(fault=name, failed=f"also {check}"):
                    self.assertFalse(self.judged(name, {*expected, check}))


class StrictReleaseReads(unittest.TestCase):
    """Fix round 7, rule S7: the tracked release file is one JSON document with each key once; ``json.loads`` read a key twice as its last value."""

    def release(self, folder: Path, first: dict[str, str] | None, last: dict[str, str], checksum_list: str = "0" * 64) -> Path:
        """A release file whose ``tables`` pin ``last`` (file name to SHA-256); with ``first``, its ``tables`` key is there twice, first pinning ``first``."""

        def tables(pins: dict[str, str]) -> str:
            return json.dumps([{"key": f"release/{name}", "sha256": digest} for name, digest in pins.items()])

        earlier = "" if first is None else f'"tables": {tables(first)}, '
        path = folder / "release.json"
        path.write_text(f'{{{earlier}"checksum_list": {json.dumps({"sha256": checksum_list})}, "tables": {tables(last)}}}\n')
        return path

    @unittest.skipUnless(present("bronze_decode"), SKIPPED)
    def test_the_decoder_refuses_a_release_file_with_a_key_twice(self) -> None:
        module = import_runner("bronze_decode")
        cache = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="release_twice_")))
        (cache / "clinical_data.csv").write_text("caseid\n")
        (cache / "SHA256SUMS.txt").write_text("")
        pinned, listed = {"clinical_data.csv": module.file_sha256(cache / "clinical_data.csv")}, module.file_sha256(cache / "SHA256SUMS.txt")
        with mock.patch.object(module, "RELEASE_FILE", self.release(cache, None, pinned, listed)):
            self.assertEqual({"clinical_data.csv", "SHA256SUMS.txt"}, set(module.fill_cache(cache, ())), "the key once")
        with mock.patch.object(module, "RELEASE_FILE", self.release(cache, {"clinical_data.csv": "1" * 64}, pinned, listed)), self.assertRaises(module.Blocked):
            module.fill_cache(cache, ())

    @unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
    def test_the_clinical_run_refuses_a_release_file_with_a_key_twice(self) -> None:
        module = import_runner("bronze_clinical_lab")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="release_twice_"))).resolve()
        tables = root / "tables"
        tables.mkdir()
        bodies = {"clinical_data.csv": b"caseid,preop_cr\r\n908,0.9\r\n", "lab_data.csv": b"caseid,dt,name,result\r\n"}
        pinned = json.loads(RELEASE_FILE.read_text())
        for table in pinned["tables"]:
            body = bodies[Path(table["key"]).name]
            (tables / Path(table["key"]).name).write_bytes(body)
            table.update(size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
        once = json.dumps(pinned)
        twice = once.replace('"tables": ', f'"tables": {json.dumps(pinned["tables"][:1])}, "tables": ', 1)
        for label, text, verified in (("the key once", once, True), ("the key twice", twice, False)):
            with self.subTest(release=label):
                path, scratch = root / f"{label}.json", root / f"scratch of {label}"
                path.write_text(text)
                with mock.patch.object(data_cache, "RELEASE_FILE", path):
                    source = module.Source(tables, "development", scratch)
                self.assertEqual((verified, verified), (source.verified, scratch.exists()), "a run takes no table that the release file does not pin")


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessieOneOffImage(unittest.TestCase):
    """Fix round 7 item 12: the PostgreSQL image of the local run's one-off (the secret files' owner) is read on this computer at setup; an absent one
    refuses the setup, named by fixed text, before anything is made."""

    def run_local(self, present_image: bool) -> tuple[list[bool], bool, str, list[list[str]]]:
        module = import_runner("stack_nessie")
        record = minimal(module, "stack_nessie")
        asked: list[list[str]] = []
        reached: list[bool] = []

        def docker(words: list[str]) -> tuple[int, str]:
            asked.append(words)
            if words[:2] == ["image", "inspect"]:
                return (0, "sha256:" + "e" * 64 + "\n") if present_image else (1, "")
            return 0, ""

        def scratch(*_: Any) -> Path:
            reached.append(True)
            raise Stop

        def launcher(_program: str, words: list[str], **_: Any) -> SimpleNamespace:
            code, out = docker(words)
            return SimpleNamespace(returncode=code, stdout=out, stderr="")

        run = SimpleNamespace(record=record, registry=gate_record(), token=RUN)
        printed = io.StringIO()
        with (
            mock.patch.object(module, "run_command", bare(launcher)),
            mock.patch.object(run_minimal, "new_names", lambda *_: True),
            mock.patch.object(run_registry, "scratch_folder", scratch),
            contextlib.redirect_stderr(printed),
            contextlib.suppress(Stop),
        ):
            module.run_local(run)
        return [item.passed for item in record.observations if item.case == IMAGES_CASE], bool(reached), printed.getvalue(), asked

    def test_an_absent_image_refuses_the_setup_by_name_before_anything_is_made(self) -> None:
        module = import_runner("stack_nessie")
        image = module.local_secrets.compose_image("postgres")
        checks, reached, printed, asked = self.run_local(present_image=False)
        self.assertEqual(([False], False), (checks, reached))
        self.assertEqual(f"the PostgreSQL image is not on this machine: pull it with docker pull {image}\n", printed)
        self.assertEqual([["image", "inspect", "--format", "{{.Id}}", image]], asked)

    def test_a_present_image_passes_the_check_and_the_setup_goes_on(self) -> None:
        checks, reached, printed, _ = self.run_local(present_image=True)
        self.assertEqual(([True], True, ""), (checks, reached, printed))


class RegisteredVolumes(unittest.TestCase):
    def test_each_local_runner_registers_each_named_volume_that_its_services_declare(self) -> None:
        for name in ("catalog_proof", "retention_stack", "bronze_decode", "bronze_clinical_lab"):
            if not present(name):
                continue
            with self.subTest(runner=name):
                module = import_runner(name)
                declared: set[str] = set()
                for service in module.SCRATCH_SERVICES:
                    declared |= set(yaml.safe_load((ROOT / "compose" / "services" / f"{service}.yml").read_text()).get("volumes") or {})
                declared |= set(getattr(module, "EXTRA_VOLUMES", ()))
                self.assertEqual(declared, set(module.VOLUMES))
                self.assertIn(module.CATALOG_VOLUME, module.VOLUMES)


class DeployedTrino:
    """The live host as the catalog proof reaches it: it keeps every command."""

    name = "live host"
    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = "surgical_risk"

    def __init__(self) -> None:
        self.commands: list[list[str]] = []

    def run(self, args: list[str], **_: Any) -> tuple[int, str, str]:
        self.commands.append(args)
        return 0, "", ""


@unittest.skipUnless(present("catalog_proof"), SKIPPED)
class CatalogProofDeployed(unittest.TestCase):
    def test_the_flag_is_gone_and_any_word_after_host_runs_nothing(self) -> None:
        module = import_runner("catalog_proof")
        self.assertFalse(hasattr(module, "ALLOW_TRINO"))
        self.assertIn("tests/e2e/deployed_faults.py", module.__doc__ or "")
        for words in (["host", "--allow-deployed-recreate=trino"], ["host", "x"], ["other"]):
            with self.subTest(words=words), mock.patch("sys.argv", ["catalog_proof", *words]), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(2, module.main())

    def test_no_command_stops_restarts_or_recreates_a_service_of_the_deployed_stack(self) -> None:
        module = import_runner("catalog_proof")
        host = DeployedTrino()
        stack = module.Stack(host, minimal(module, "catalog_proof"))
        for verb in ("up", "restart", "stop", "start", "kill", "rm", "down"):
            with self.subTest(verb=verb), self.assertRaises(RuntimeError):
                stack.compose_run(verb, "trino")
        with self.assertRaises(RuntimeError):
            stack.pin_trino("tag", "pin.env")
        self.assertEqual([], host.commands)

    def test_on_the_host_no_case_reads_trino_at_a_tag_or_restarts_it(self) -> None:
        module = import_runner("catalog_proof")
        reached: list[str] = []
        proof = module.Proof.__new__(module.Proof)
        proof.record = minimal(module, "catalog_proof")
        proof.stack = module.Stack(DeployedTrino(), proof.record)
        # The stand-in first write gives a claim (the gate's merge is stubbed here): run_cases reads only its document.
        first = proven_gate.Proven(proven_gate.State.CLAIMED, "proof_x", "a" * 64, {"branch": "proof_x", "rows": 10})
        proof.first_write = lambda: first
        proof.merge_and_tag = lambda *_: ("m", "t")
        for name in ("read_at_tag", "read_only", "exec_transport", "later_write", "failed_job", "restart", "limits_and_users", "bounded_failures",
                     "main_after_merge", "too_small_limit"):  # fmt: skip
            setattr(proof, name, lambda *_, name=name: reached.append(name))
        with mock.patch.object(module, "ports_case", lambda *_: reached.append("ports")):
            module.run_cases(proof, "", None)
        self.assertEqual(["main_after_merge", "failed_job", "limits_and_users", "bounded_failures", "ports"], reached)


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class StalledJobs(unittest.TestCase):
    def stack(self, engine: Callable[[list[str]], tuple[int, str]]) -> tuple[Any, Any]:
        module = import_runner("bronze_clinical_lab")
        registry = registry_in(self)
        stack = module.Stack(Path("/nonexistent"), minimal(module, "bronze_clinical_lab"), registry, f"p5-clinlab-{RUN}", f"image:{RUN}")
        self.enterContext(mock.patch.object(run_registry, "local_docker", lambda _: engine))
        return module, stack

    def test_a_stalled_write_runs_again_on_a_new_registered_branch_and_deletes_no_reference(self) -> None:
        module, stack = self.stack(lambda words: (1, "") if words[1] == "inspect" else (0, ""))
        asked: list[str] = []

        def sealed(arguments: list[str], branch: str, *_: Any, **__: Any) -> tuple[int, dict[str, Any], float, bool]:
            asked.append(branch)
            return (124, {}, 1.0, True) if len(asked) == 1 else (0, {}, 1.0, False)

        stack.sealed_container = sealed
        names = iter([f"bronze_a_{RUN}_2"])
        code, _, _, branch = stack.job("write", f"bronze_a_{RUN}", "a" * 64, retry=lambda: next(names))
        self.assertEqual((0, f"bronze_a_{RUN}_2", [f"bronze_a_{RUN}", f"bronze_a_{RUN}_2"]), (code, branch, asked))
        self.assertFalse(hasattr(module.Stack, "forget"))

    def test_a_stalled_container_that_is_not_proven_gone_stops_the_run(self) -> None:
        removals: list[list[str]] = []
        started: list[bool] = []

        def engine(words: list[str]) -> tuple[int, str]:
            if not started:
                # The read of the job's name before its launch finds no container of that name.
                return (1, "") if words[1] == "inspect" else (0, "")
            if words[1] == "inspect":
                return 0, inspect_reply(words, {"com.docker.compose.project": f"p5-clinlab-{RUN}"})
            # The gate's listing of the volumes before the run's first one-off reads this engine too (``run_registry.local_docker``).
            if words[:2] != ["volume", "ls"]:
                removals.append(words)
            return 0, ""

        module, stack = self.stack(engine)

        names = OneOffEngine(lambda *_: (1, "", ""))

        def run(program: str, arguments: list[str], **_: Any) -> Any:
            read = names.name_read(docker_words(program, arguments)[0])
            if read is not None:
                return read
            launched()
            started.append(True)
            raise TimeoutExpired([program], 1)

        # The job's one-off runs through the gate (``proven_gate.one_off``).
        self.enterContext(mock.patch.object(proven_gate, "run_command", run))
        with self.assertRaises(RuntimeError):
            stack.container("", ["numbering"], python_helper=True)
        self.assertEqual([f"p5-clinlab-{RUN}-job-1"] * module.STALL_REMOVAL_ROUNDS, [words[-1] for words in removals])


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class RetentionLifecycleFolder(unittest.TestCase):
    def test_the_planted_terraform_files_are_written_only_inside_the_runs_registered_folder(self) -> None:
        module = import_runner("snapshot_retention")
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="lifecycle_")))
        record = minimal(module, "snapshot_retention")
        seen: list[Path] = []

        def declared(folder: Any) -> list[str]:
            seen.append(Path(folder))
            return []

        with mock.patch.object(module.lifecycle, "declared_problems", declared):
            module.lifecycle_checks(record, scratch)
        written = [path for path in seen if path != Path(module.lifecycle.INFRA_FOLDER)]
        self.assertTrue(written)
        self.assertEqual([], [path for path in written if scratch not in path.parents])


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class RetentionBranches(unittest.TestCase):
    def test_a_branch_of_the_run_is_removed_only_through_the_cleaner_at_its_confirmed_head(self) -> None:
        module = import_runner("snapshot_retention")
        nessie = HostNessie()
        retention = module.Retention.__new__(module.Retention)
        retention.registry = registry_in(self)
        retention.nessie = nessie
        retention.entries = {}
        name = f"in_flight_{RUN}"
        retention.create(name)
        retention.drop(name)
        self.assertNotIn(name, nessie.references)
        moved = f"property_{RUN}"
        retention.create(moved)
        nessie.commit(moved, nessie.head(moved), "another", [module.proof.put_namespace("catalog_proof", "x")])
        with self.assertRaises(RuntimeError):
            retention.drop(moved)
        self.assertIn(moved, nessie.references)


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class RetentionVolumeReads(unittest.TestCase):
    def test_a_read_of_the_warehouse_volume_is_marked_before_it_runs_and_its_survivor_is_the_run_s(self) -> None:
        # The one-off reads the run's warehouse volume as root. Its client ends with an exit of its own (125) and leaves it running: only a launch that was
        # marked before it ran lets the engine's labels of its exact name prove it the run's, so the teardown removes it.
        module = import_runner("snapshot_retention")
        retention = module.Retention.__new__(module.Retention)
        retention.registry, retention.volume_runs = registry_in(self), 0
        project = f"p6-retention-{RUN}"
        label = f"{run_registry.COMPOSE_LABEL}={project}"
        retention.env = SimpleNamespace(project=project, volume=f"{project}_lake_warehouse", image=f"surgical-risk-spark:{RUN}")
        engine, names = SlotEngine(), OneOffEngine(lambda *_: (1, "", ""))
        marked: list[bool] = []

        def run(program: str, words: list[str], **_: Any) -> SimpleNamespace:
            read = names.name_read(docker_words(program, words)[0])
            if read is not None:
                return read
            launched()
            (entry,) = retention.registry.entries("container")
            marked.append(retention.registry.sent(entry))
            engine.add("container", words[words.index("--name") + 1], label, running=True)
            return SimpleNamespace(returncode=125, stdout="", stderr="")

        # The gate runs the one-off (``proven_gate.one_off``): its command is the stand-in.
        with mock.patch.object(run_registry, "local_docker", lambda _: engine), mock.patch.object(proven_gate, "run_command", run):
            self.assertEqual(125, retention.volume_command("true")[0])
            self.assertEqual([True], marked, "the launch was not marked before it ran")
            run_registry.Cleaner(retention.registry, engine).settle_launched()
        (entry,) = retention.registry.entries("container")
        self.assertTrue(retention.registry.owns(entry))


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class RetentionReceipts(unittest.TestCase):
    def retention(self, nessie: Any) -> tuple[Any, Any]:
        module = import_runner("snapshot_retention")
        retention = module.Retention.__new__(module.Retention)
        retention.registry, retention.nessie, retention.suffix = registry_in(self), nessie, RUN
        retention.entries, retention.properties = {}, 0
        return module, retention

    def test_a_property_edit_is_merged_only_after_its_fixed_line(self) -> None:
        # Fix round 8 item 4: the receipt without its newline, or twice, is no receipt.
        cases = (("", False), ("PROPERTY\n", False), ("PROPERTY set and more\n", False), ("PROPERTY set", False), ("PROPERTY set\nPROPERTY set\n", False))
        # Fix round 10 item 1, rule S8: the receipt closes the output; any line after it, a blank one too, makes the read unproved.
        tails = (("PROPERTY set\nunexpected follow-on\n", False), ("PROPERTY set\n\n", False), ("PROPERTY set\nPROPERTY", False))
        for text, taken in (*cases, *tails, ("PROPERTY set\n", True), ("a line of Spark\nPROPERTY set\n", True)):
            with self.subTest(text=text):
                nessie = HostNessie()
                module, retention = self.retention(nessie)
                # A merge needs a main with a first commit.
                nessie.commit("main", nessie.head("main"), "first", [module.proof.put_namespace("catalog_proof")])
                branch = f"property_{RUN}_1"
                moved: list[str] = []

                def job(
                    code: str, *_: Any, nessie: Any = nessie, module: Any = module, branch: str = branch, text: str = text, moved: list[str] = moved
                ) -> Any:
                    nessie.commit(branch, nessie.head(branch), "a property", [module.proof.put_namespace("catalog_proof", "x")])
                    moved.append(nessie.head(branch))
                    return 0, text, ""

                retention.python_job = job
                if taken:
                    retention.set_property("gc.enabled", "true")
                    self.assertNotIn(branch, nessie.references)
                    continue
                with self.assertRaisesRegex(RuntimeError, module.NOT_SET):
                    retention.set_property("gc.enabled", "true")
                self.assertNotEqual(moved[0], retention.registry.hash_of(retention.entries[branch]))
                self.assertEqual(moved[0], nessie.head(branch))

    def tags_and_side(self, wrong: bool) -> tuple[bool, bool, bool, bool]:
        """The tag cases of the retention run on a stand-in Nessie. With ``wrong``, run B's tag step makes a branch where its tag belongs and prints no
        receipt, and the side job's whole reply names another branch while a branch of the side's name, not the run's, already exists. Gives the second tag's
        verdict, the unmerged-commit case's verdict, whether a DELETE of the side branch was sent and whether the side branch is still there."""
        nessie = HostNessie()
        module, subject = self.retention(nessie)
        subject.record = minimal(module, "snapshot_retention")
        subject.record.bind(subject.registry)
        subject.scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="retention_case_")))
        # A tag is registered under the run's token (``Retention.tag_command``).
        subject.run_a, subject.run_b = f"a{RUN}", f"b{RUN}"
        side = f"unmerged_{subject.suffix}"
        nessie.commit("main", nessie.head("main"), "initial", [module.proof.put_namespace("example")])
        if wrong:
            nessie.create_branch(side, "main")
            nessie.commit(side, nessie.head(side), "existing", [module.proof.put_namespace("example", "existing")])

        def job(arguments: list[str]) -> tuple[int, str, str, float]:
            branch = arguments[arguments.index("--branch") + 1]
            if not wrong:
                nessie.create_branch(branch, "main")
                nessie.commit(branch, nessie.head(branch), "write", [module.proof.put_namespace("example", "new")])
            fields = {
                "branch": "another_branch" if wrong else branch, "branch_hash": nessie.head(branch), "table": module.TABLE, "rows": 5, "snapshot_id": 1,
                "spark_version": "4.1.4", "python_version": "3.14.0", "uid": 1, "memory_limit_mib": 1, "jvm_max_heap_mib": 1,
            }  # fmt: skip
            # The job's error output is its created row and then the row of its exit (``catalog_proof.job_answer``).
            closed = results.line("catalog_proof_branch_created") + results.line("exited_0")
            return 0, "RESULT " + json.dumps(fields) + "\n", closed, 1.0

        def write(rows: int) -> tuple[Any, dict[str, Any]]:
            # The workload's write: a commit on a branch of the run, merged into main through the gate, whose confirmed merge the tag command takes.
            branch = f"write_{rows}_{RUN}"
            nessie.create_branch(branch, "main")
            operations = [module.proof.put_namespace("example", f"n{rows}")]
            written = proven_gate.commit(nessie, subject.registry, branch, nessie.head(branch), "write", operations)[0]
            return proven_gate.merge(nessie, subject.registry, written, "main", "merge", failed=list), {"snapshot_id": rows}

        def tag_command(_program: str, arguments: list[str], **_: Any) -> SimpleNamespace:
            """The tag module's command as the gate runs it (``proven_gate.tag_run``), answered by ``tag``."""

            def given(flag: str) -> str | None:
                return arguments[arguments.index(flag) + 1] if flag in arguments else None

            code, out, err = tag(str(given("--run-id")), str(given("--hash")), Path(str(given("--run-folder"))), given("--trunk"))
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        def tag(run_id: str, value: str, folder: Path, trunk: str | None = None) -> tuple[int, str, str]:
            name = f"run-{run_id}"
            if run_id == subject.run_b and wrong:
                nessie.create_branch(name, "main")
                return 0, "unexpected reply\n", ""
            if trunk:
                return 1, "", results.line("the_trunk_argument_is_not_nessie")
            if run_id in (subject.run_a + "x", subject.run_a + "u"):
                return 1, "", results.line("hash_not_on_trunk")
            if run_id == subject.run_a + "r" or name in nessie.references and value != nessie.head(name):
                return 1, "", results.line("record_other_run")
            word = "unchanged"
            if name not in nessie.references:
                word = "tagged"
                nessie.create_tag(name, value, "main")
                folder.mkdir()
                snapshot = module.ROW_COUNTS[0 if run_id == subject.run_a else 1]
                (folder / "data_version.json").write_text(
                    json.dumps({"tag": name, "hash": value, "tables": [{"snapshot_id": snapshot, "table": module.TABLE}]})
                )
            return 0, f"{word}: {name} is at {value} with 1 tables, recorded in {folder / 'data_version.json'}\n", results.line("exited_0")

        subject.write, subject.stack, subject.env = write, SimpleNamespace(job=job), SimpleNamespace(nessie_port=1)
        with mock.patch.object(proven_gate, "run_command", tag_command):
            subject.workload_and_tags()
        verdicts = {item.case: item.passed for item in subject.record.observations}
        deleted = any(method == "DELETE" and f"/trees/{side}@" in url for method, url in nessie.calls)
        return verdicts["second tag"], verdicts["a commit that exists only on an unmerged branch"], deleted, side in nessie.references

    def test_a_side_branch_is_claimed_and_deleted_and_a_second_tag_passes_only_from_their_whole_answers(self) -> None:
        # Fix round 10 item 2, rule S8: the side job's reply is read in the closed form of write() (branch, table, rows, snapshot type) before its branch is
        # claimed or deleted, and the second tag needs its whole TAG receipt and a TAG at run B's hash. The control passes all of them.
        self.assertEqual((True, True, True, False), self.tags_and_side(wrong=False))
        self.assertEqual((False, False, False, True), self.tags_and_side(wrong=True))

    def test_the_property_script_prints_the_fixed_line_after_its_statement(self) -> None:
        module = import_runner("snapshot_retention")
        script = module.PROPERTY_SCRIPT % ("b", "k", "v")
        self.assertLess(script.index("SET TBLPROPERTIES"), script.index(f"print('{module.PROPERTY_RECEIPT}')"))


class WholeListings(unittest.TestCase):
    """A check that a reference was not made reads every page of Nessie's listing."""

    def many(self) -> Any:
        nessie = HostNessie()
        for number in range(5):
            nessie.create_branch(f"b{number}_{RUN}", "main")
        return nessie

    @unittest.skipUnless(present("snapshot_retention"), SKIPPED)
    def test_the_retention_run_reads_every_page(self) -> None:
        module = import_runner("snapshot_retention")
        nessie = self.many()
        retention = module.Retention.__new__(module.Retention)
        retention.nessie = nessie
        self.assertEqual(set(nessie.references), set(retention.references()))

    @unittest.skipUnless(present("bronze_decode"), SKIPPED)
    def test_the_decoder_run_reads_every_page(self) -> None:
        nessie = self.many()
        self.assertEqual(sorted(nessie.references), sorted(import_runner("bronze_decode").nessie_names(nessie)))


class Stop(Exception):
    """Ends the decoder's cases once the check under test is made."""


@unittest.skipUnless(present("bronze_decode"), SKIPPED)
class IndependentReader(unittest.TestCase):
    """The independent reader of the case files runs once, and its reply is used only with the exit code of that run."""

    TABLES = ("numeric_observations", "waveform_seconds", "tracks", "string_events")
    MOVED = "MOVED " + json.dumps({f"{case}/{track}": 1 for case in (1147, 5754) for track in ("SNUADC/ECG_II", "SNUADC/PLETH")}) + "\n"

    def run_cases(self, answers: list[tuple[int, str]], cases: tuple[int, ...] = (908, 1147, 5754)) -> tuple[Any, list[int]]:
        module = import_runner("bronze_decode")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="decoder_reader_")))
        for folder in ("landed", "out", "cache"):
            (root / folder).mkdir()
        (root / "reference.json").write_text("{}")
        launches: list[int] = []
        record = minimal(module, "bronze_decode")
        decodes: list[str] = []

        def decode(branch: str, *_: Any, **__: Any) -> tuple[int, dict[str, Any], str, float]:
            if decodes:
                raise Stop
            decodes.append(branch)
            tables = {name: {"rows": 1, "duplicate_keys": 0, "checksum": "x"} for name in ("a", "b", "c", "d")}
            return 0, {"tables": tables, "branch_hash": "h"}, "", 0.0

        def container(image: str, mounts: list[str], program: list[str], timeout: float = 0) -> tuple[int, str, str]:
            if program[:2] == ["-c", module.LIBRARY_READ]:
                code, out = answers[min(len(launches), len(answers) - 1)]
                launches.append(code)
                line = comparison_line()
                for name in self.TABLES:
                    (root / "out" / "library" / f"{name}.tsv").write_text(line([name], "payload"))
                out += "WRITTEN " + json.dumps(dict.fromkeys(self.TABLES, 1)) + "\n"
                return code, out, out
            return 0, "Parity ran\n", ""

        nessie = SimpleNamespace(reference=lambda name: SimpleNamespace(hash="h"), entries=lambda name: [])
        run = SimpleNamespace(
            cases=cases, suffix=RUN, scratch=root, out=root / "out", cache=root / "cache", image="image", record=record, nessie=nessie,
            decode=decode, container=container, script=lambda *_: (0, "", "", 0.0),
        )  # fmt: skip
        with (
            mock.patch.object(module, "land", lambda *_, **__: (None, root / "reference.json", {})),
            mock.patch.object(module, "compare", lambda *_: {}),
            self.assertRaises(Stop),
        ):
            module.run_cases(run, {})
        return record, launches

    def check_of(self, record: Any) -> bool:
        return any(item.passed for item in record.observations if item.case == "samples that rounding would move")

    def test_a_reader_that_failed_is_not_run_again_and_its_check_fails(self) -> None:
        record, launches = self.run_cases([(1, self.MOVED), (0, self.MOVED)])
        self.assertEqual([1], launches)
        self.assertFalse(self.check_of(record))

    def test_a_reader_that_failed_fails_the_measurement_also_when_neither_measured_case_was_decoded(self) -> None:
        record, _ = self.run_cases([(1, "")], cases=(908,))
        self.assertFalse(self.check_of(record))

    def test_the_reply_of_a_program_that_failed_is_not_used(self) -> None:
        module = import_runner("bronze_decode")
        found = module.accepted_reply(minimal(module, "bronze_decode"), 1, self.MOVED, module.moved_form((1147, 5754)), "MOVED ")
        self.assertEqual((1, {}), found)

    def test_a_reply_of_the_reader_that_is_not_in_its_form_fails_the_measurement_also_when_neither_measured_case_was_decoded(self) -> None:
        # Fix round 10 item 6, rule S8: with neither measured case selected, a malformed MOVED reply passed; and the keys of the reply are derived from the
        # selected cases, so a track of a case that the run did not select is no answer of this read.
        moved_42 = "MOVED " + json.dumps({"42/SNUADC/ECG_II": 0}) + "\n"
        record, _ = self.run_cases([(0, moved_42)], cases=(42,))
        self.assertTrue(self.check_of(record))
        for label, out in (
            ("malformed", "MOVED malformed\n"),
            ("a case that was not selected", "MOVED " + json.dumps({"1147/SNUADC/ECG_II": 0}) + "\n"),
            ("no MOVED line", ""),
        ):
            with self.subTest(label):
                record, _ = self.run_cases([(0, out)], cases=(42,))
                self.assertFalse(self.check_of(record))

    def test_the_one_read_that_passed_gives_the_measurement(self) -> None:
        record, launches = self.run_cases([(0, self.MOVED)])
        self.assertEqual([0], launches)
        self.assertTrue(self.check_of(record))


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class ClinicalReceipts(unittest.TestCase):
    """A helper that changed a branch is believed only when it printed its fixed lines."""

    def lab(self, out: str) -> tuple[Any, Any, Any]:
        module = import_runner("bronze_clinical_lab")
        registry = registry_in(self)
        nessie = HostNessie()
        stack = module.Stack.__new__(module.Stack)
        stack.registry, stack.stalls = registry, 0
        stack.container = lambda *_, **__: (0, out, "", 0.0)
        record = minimal(module, "bronze_clinical_lab")
        return module, module.Run(stack, nessie, SimpleNamespace(folder=Path("/nonexistent")), record, registry), nessie

    def test_an_edit_is_taken_only_with_its_one_fixed_line(self) -> None:
        for out, edited in (("", False), ("edited rows\n", False), ("edited\nedited\n", False), ("edited\nunexpected follow-on\n", False), ("edited\n", True)):
            with self.subTest(out=out):
                _, run, _ = self.lab(out)
                self.assertEqual((0, edited), run.stack.edit("b", ["delete"]))

    def test_the_stand_in_tables_are_merged_only_after_the_line_of_each_table(self) -> None:
        line = "wrote raw_records.clinical_data\nwrote raw_records.lab_data\n"
        # Fix round 10 item 1, rule S8: the two receipts close the output; a line after them is no proved write, and nothing is merged.
        tails = ((line + "unexpected follow-on\n", False), (line + "\n", False), (line.replace("\n", "\na line\n", 1) + "x\n", False))
        for out, merged in (("", False), (line.split("\n")[0] + "\n", False), (line * 2, False), *tails, (line, True), ("a line of Spark\n" + line, True)):
            with self.subTest(out=out):
                module, run, nessie = self.lab(out)
                nessie.commit("main", nessie.head("main"), "seed", [{"type": "PUT", "key": {"elements": ["raw_records"]}, "content": {"type": "NAMESPACE"}}])

                def helper(_module: str, arguments: list[str], out: str = out, nessie: Any = nessie, **__: Any) -> tuple[int, str, str, float]:
                    branch = arguments[arguments.index("--branch") + 1]
                    for snapshot, table in enumerate(("clinical_data", "lab_data")):
                        content = {"type": "ICEBERG_TABLE", "metadataLocation": "file:/synthetic/m", "snapshotId": snapshot}
                        nessie.commit(branch, nessie.head(branch), table, [{"type": "PUT", "key": {"elements": ["raw_records", table]}, "content": content}])
                    return 0, out, "", 0.0

                run.stack.container = helper
                with mock.patch.object(nessie, "merge", wraps=nessie.merge) as merge:
                    found = run.stand_in()
                self.assertEqual(merged, bool(found))
                self.assertEqual(merged, merge.called)


@unittest.skipUnless(present("bronze_host"), SKIPPED)
class BronzeHostTags(unittest.TestCase):
    def run_of(self, nessie: Any) -> tuple[Any, Any]:
        module = import_runner("bronze_host")
        registry = registry_in(self, "abc123")
        run = module.HostRun.__new__(module.HostRun)
        run.nessie, run.registry, run.record = nessie, registry, minimal(module, "bronze_host")
        run.prefix, run.tag, run.suffix = "p5h_abc123", "run-p5h_abc123", "abc123"
        run.entries, run.kept = {}, []
        return module, run

    def test_a_tag_is_registered_before_it_is_posted_and_kept_only_after_every_check(self) -> None:
        nessie = HostNessie()
        module, run = self.run_of(nessie)
        posted: list[list[str]] = []
        made = nessie.create_tag

        def create(name: str, *arguments: Any) -> Any:
            posted.append([entry.name for entry in run.registry.entries("tag")])
            return made(name, *arguments)

        nessie.create_tag = create  # type: ignore[method-assign,assignment]
        nessie.create_branch("t", "main")
        head = nessie.head("t")
        prepared = SimpleNamespace(tag=run.tag, hash=head)

        def post(client: Any, found: Any) -> Any:
            client.create_tag(found.tag, found.hash, "t")
            return SimpleNamespace(created=True, hash=found.hash)

        with mock.patch.object(module, "checked_tag_facts", lambda *_: prepared), mock.patch.object(module, "create_tag", post):
            run.tag_trunk("t", head, {})
        self.assertEqual([[run.tag]], posted)
        self.assertEqual([run.tag], [entry.name for entry in run.kept])
        self.assertEqual(head, run.registry.hash_of(run.kept[0]))
        _, refused = self.run_of(nessie)
        found_there = mock.patch.object(module, "create_tag", lambda *_: SimpleNamespace(created=False, hash=head))
        with mock.patch.object(module, "checked_tag_facts", lambda *_: prepared), found_there, self.assertRaises(module.TagProblem):
            refused.tag_trunk("t", head, {})
        self.assertEqual(([], None), (refused.kept, refused.registry.hash_of(refused.entries[refused.tag])))

    def test_the_cleanup_keeps_the_verified_tag_and_fails_for_a_tag_that_it_did_not_verify(self) -> None:
        nessie = HostNessie()
        _, run = self.run_of(nessie)
        entry = run.registry.add("tag", run.tag)
        nessie.create_tag(run.tag, nessie.head("main"), "main")
        run.registry.confirm(entry, nessie.head("main"))
        cleaner = run_registry.Cleaner(run.registry, lambda _: (0, ""), nessie=nessie)
        self.assertFalse(cleaner.read_back(run.kept))
        run.kept.append(entry)
        self.assertTrue(cleaner.read_back(run.kept))
        self.assertIn(run.tag, nessie.references)


@unittest.skipUnless(present("bronze_host"), SKIPPED)
class BronzeHostBranches(unittest.TestCase):
    def run_of(self, nessie: Any) -> tuple[Any, Any]:
        module = import_runner("bronze_host")
        run = module.HostRun.__new__(module.HostRun)
        run.nessie, run.registry, run.record = nessie, registry_in(self, "abc123"), minimal(module, "bronze_host")
        run.prefix, run.suffix, run.entries, run.free, run.kept = "p5h_abc123", "abc123", {}, set(), []
        return module, run

    def test_a_branch_is_registered_before_its_creation_and_a_creation_that_a_stop_hid_has_no_head(self) -> None:
        nessie = HostNessie()
        _, run = self.run_of(nessie)
        made = nessie.create_reference

        class Stop(Exception):
            pass

        def create_then_stop(*arguments: Any) -> Any:
            made(*arguments)
            raise Stop

        nessie.create_reference = create_then_stop  # type: ignore[method-assign,assignment]
        with self.assertRaises(Stop):
            run.make("p5h_abc123_trunk", "main")
        entry = run.entries["p5h_abc123_trunk"]
        self.assertIsNone(run.registry.hash_of(entry))
        cleaner = run_registry.Cleaner(run.registry, lambda _: (0, ""), nessie=nessie)
        self.assertFalse(cleaner.remove(entry))
        self.assertIn("p5h_abc123_trunk", nessie.references)

    def test_a_head_is_never_the_first_record_of_a_branch(self) -> None:
        _, run = self.run_of(HostNessie())
        with self.assertRaises(KeyError):
            run.take("p5h_abc123_trunk", "a" * 64)
        self.assertEqual([], run.registry.entries("branch"))

    def test_a_job_s_branch_is_registered_before_the_job_and_confirmed_only_from_the_hash_that_the_job_named(self) -> None:
        nessie = HostNessie()
        module, run = self.run_of(nessie)
        with self.assertRaises(ValueError):
            run.name("not_a_base")
        name = run.fresh("a")
        self.assertIsNone(run.registry.hash_of(run.entries[name]))
        nessie.create_branch(name, "main")
        nessie.commit(name, nessie.head(name), "write", [module.put_namespace("bronze")])
        self.assertFalse(run.adopt(name, "e" * 64, code=0))
        self.assertIsNone(run.registry.hash_of(run.entries[name]))
        self.assertTrue(run.adopt(name, nessie.head(name), code=0))
        self.assertEqual(nessie.head(name), run.registry.hash_of(run.entries[name]))


class HeldOutSizeWording(unittest.TestCase):
    """The rule that reads the saved texts catches each wording that says how much held-out or test-set data there is."""

    def test_a_number_beside_held_out_or_test_set_words_and_a_lone_held_out_case_are_caught(self) -> None:
        for text in (
            "only the cases of the sample have rows, and one of them is moved to a synthetic patient of the test set: the held-out checks read its keys",
            "One development case is moved to a synthetic patient of the held-out set, so that the held-out checks have rows to read.",
            "the held-out case is never named",
            "the file held neither the held-out case number nor its patient number",
            "the stand-in holds 3 held-out cases",
            "the test set holds two patients",
            "a held-out row lost in each of the four tables",
            "both held-out flags are set",
            "that scan of the held-out numbers finds those two numbers only",
            "The sole held-out patient is part of the synthetic stand-in.",
            "the only held-out case is synthetic",
            "a lone held patient is planted",
        ):
            with self.subTest(text=text):
                self.assertEqual([text], held_out_sizes([text]))

    def test_held_out_wording_without_a_size_and_numbers_beside_other_words_pass(self) -> None:
        for text in (
            "the held-out checks read their keys and nothing of the test cases",
            "no held-out case is named",
            "the files are pinned by SHA-256 and the run uses no case of a test slot",
            "a held-out reading lost",
            "the held-out case numbers and patient numbers are never saved",
            "a step that gives no result within 1800 seconds fails the run",
        ):
            with self.subTest(text=text):
                self.assertEqual([], held_out_sizes([text]))


@unittest.skipUnless(present("silver_reconcile"), SKIPPED)
class ReconcileTestSlots(unittest.TestCase):
    """The reconciliation run takes the cases that no run reads from the test slots of the candidate list, so that its script names none of them."""

    def test_a_candidate_list_that_names_no_test_slot_cannot_show_that_the_sample_holds_none(self) -> None:
        module = import_runner("silver_reconcile")
        record = minimal(module, "silver_reconcile")
        candidates = [item for item in read_candidates(CANDIDATES_FILE) if not item.slot.endswith("_test")]
        nothing = Path("/nonexistent")
        with (
            mock.patch.object(module, "read_candidates", lambda _: candidates),
            mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout=f"{10**12}\n", stderr="")),
            mock.patch.object(module, "LANDED_CACHE", nothing),
            mock.patch.object(module, "EXTRA_CACHE", nothing),
        ):
            module.preflight(record, nothing)
        (found,) = [item for item in record.observations if item.case == "the case files"]
        self.assertFalse(found.passed)
        self.assertIn("no test case among them: False", found.observed)

    def test_a_list_that_names_no_test_slot_lets_no_setup_begin_although_every_other_input_is_valid(self) -> None:
        module = import_runner("silver_reconcile")
        every = read_candidates(CANDIDATES_FILE)
        pins = {f"{item.case:04d}.vital": item.sha256 for item in every}
        cache = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="minimal_cache_")))
        (cache / "vital_files").mkdir()
        for case in module.CASES:
            (cache / "vital_files" / f"{case:04d}.vital").write_bytes(b"stand-in")
        for candidates, begins in ((every, True), ([item for item in every if not item.slot.endswith("_test")], False)):
            with (
                self.subTest(begins=begins),
                mock.patch.object(module, "read_candidates", lambda _, candidates=candidates: candidates),
                mock.patch.object(module, "run_command", lambda *_, **__: SimpleNamespace(returncode=0, stdout=f"{10**12}\n", stderr="")),
                mock.patch.object(module, "file_sha256", lambda path: pins[Path(path).name]),
                mock.patch.object(data_cache, "real_pin", lambda relative: data_cache.Pin(relative, len(b"stand-in"), pins[Path(relative).name])),
                mock.patch.object(module, "LANDED_CACHE", cache),
                mock.patch.object(module, "EXTRA_CACHE", cache),
            ):
                record = minimal(module, "silver_reconcile")
                self.assertEqual(begins, module.preflight(record, cache) is not None, [item.observed for item in record.observations])


class SilverMemoryRule(unittest.TestCase):
    """The preflight of these runners asks the Docker daemon for the memory limits of the services that the run starts plus the host reserve of
    ``compose/limits.yml`` (the owner's one memory rule), and fails when ``docker info`` fails or prints no number."""

    RUNNERS = ("silver_labels", "silver_reconcile")

    def held(self, name: str, code: int, stdout: str) -> bool:
        module = import_runner(name)
        record = minimal(module, name)
        answer = SimpleNamespace(returncode=code, stdout=stdout, stderr="")
        nothing = Path("/nonexistent")
        with contextlib.ExitStack() as patches:
            patches.enter_context(mock.patch.object(module, "run_command", lambda *_, **__: answer))
            for cache in ("LANDED_CACHE", "EXTRA_CACHE"):
                if hasattr(module, cache):
                    patches.enter_context(mock.patch.object(module, cache, nothing))
            module.preflight(record, *([nothing] if name == "silver_reconcile" else []))
        (found,) = [item for item in record.observations if item.case == "preflight"]
        return bool(found.passed)

    def needed_bytes(self, name: str) -> int:
        services = import_runner("spark_launch").service_names(import_runner(name).SPARK_JOBS)
        limits = load_limits()
        return (sum(limits.services[item].memory_limit_mib for item in ("postgres", "nessie", *services)) + limits.host_reserve_mib) * 1024 * 1024

    def test_the_limits_of_the_services_plus_the_host_reserve_are_enough_and_one_byte_less_is_not(self) -> None:
        for name in self.RUNNERS:
            if not present(name):
                continue
            with self.subTest(runner=name):
                needed = self.needed_bytes(name)
                self.assertEqual((True, False), (self.held(name, 0, f"{needed}\n"), self.held(name, 0, f"{needed - 1}\n")))

    def test_a_failed_or_unreadable_docker_info_fails_the_check(self) -> None:
        for name in self.RUNNERS:
            if not present(name):
                continue
            for code, stdout in ((1, str(10**15)), (0, ""), (0, "no number\n"), (0, "-1\n"), (0, "1.5e15\n")):
                with self.subTest(runner=name, code=code, stdout=stdout):
                    self.assertFalse(self.held(name, code, stdout))


class SilverSparkStreams(unittest.TestCase):
    """No stream of a Spark one-off of the Silver labels and reconciliation runners can reach a container log: a sealed job's two streams are discarded inside
    the container, and every one-off, also a stand-in whose reply the host captures, runs with Docker's logging off."""

    def launches(self, name: str) -> list[tuple[str, list[str], Path]]:
        """Each way in which the runner sends a Spark one-off, sent once to a stand-in: its kind, its command and the folder of its Compose files."""
        module = import_runner(name)
        found: list[tuple[str, list[str], Path]] = []
        if name == "silver_labels":
            ways: list[tuple[str, Callable[[Any], object]]] = [
                ("sealed", lambda stack: stack.silver("verify", "b")),
                ("sealed", lambda stack: stack.split("b", "trunk")),
                ("stand-in", lambda stack: stack.stand_in("held_flag", "b")),
            ]
        else:
            ways = [
                ("sealed", lambda stack: stack.reconcile("b")),
                ("sealed", lambda stack: stack.silver_signals("b", "trunk")),
                ("sealed", lambda stack: stack.silver_cases("b", "trunk")),
                ("stand-in", lambda stack: stack.stand_in("append_case", "b")),
            ]
        for kind, send in ways:
            root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="minimal_streams_")))
            stack = module.Stack(root, "probe", root, minimal(module, name))
            sent: list[list[str]] = []

            def run(command: list[str], *_: Any, sent: list[list[str]] = sent, **__: Any) -> tuple[int, str, str]:
                sent.append(command)
                return 0, "", ""

            stack.run = with_a_free_slot(run)
            stack.watch = lambda done, stalled: None
            stack.write_spec({})
            with contextlib.suppress(RuntimeError):
                send(stack)
            (command,) = [command for command in sent if "run" in command]
            found.append((kind, command, root))
        return found

    def present_runners(self) -> list[str]:
        return [name for name in ("silver_labels", "silver_reconcile") if present(name)]

    def test_a_sealed_job_s_two_streams_are_discarded_by_the_container_s_entry_point(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="minimal_python_")))
        program = folder / "python"
        program.write_text('#!/bin/sh\necho "a held-out value"\necho "a held-out value" >&2\nexit 7\n')
        program.chmod(0o700)
        for name in self.present_runners():
            for number, (kind, command, _) in enumerate(self.launches(name)):
                if kind != "sealed":
                    continue
                with self.subTest(runner=name, launch=number):
                    self.assertEqual("sh", command[command.index("--entrypoint") + 1])
                    words = command[command.index("-c", command.index("--entrypoint") + 2) :]
                    self.assertIn("spark.jobs.", " ".join(words))
                    # The words after the service are what the container's shell gets: run here by the same shell, with a Python that writes to both streams.
                    done = run_command("/bin/sh", words, env={"PATH": f"{folder}:/usr/bin:/bin"}, timeout=30)
                    self.assertEqual((7, "", ""), (done.returncode, done.stdout, done.stderr))

    def test_every_spark_one_off_runs_with_docker_s_logging_off(self) -> None:
        for name in self.present_runners():
            for number, (kind, command, _) in enumerate(self.launches(name)):
                with self.subTest(runner=name, launch=number, kind=kind):
                    services = import_runner("spark_launch").service_names(import_runner(name).SPARK_JOBS)
                    (service,) = [word for word in command if word in services]
                    files = [Path(command[index + 1]) for index, word in enumerate(command[: command.index("run")]) if word == "--file"]
                    drivers = [yaml.safe_load(path.read_text())["services"].get(service, {}).get("logging") for path in files if path.name != "compose.yml"]
                    self.assertIn({"driver": "none"}, drivers)


class SentOnlyWhenSubmitted(unittest.TestCase):
    """A one-off's creations become provable by label only when its Compose command is submitted: after the slot check, never before it."""

    def setUp(self) -> None:
        separate_runs(self)

    RUNNERS = ("catalog_proof", "snapshot_retention", "bronze_decode", "silver_patient_split", "silver_labels", "silver_reconcile")

    def test_a_slot_read_that_fails_submits_nothing_and_marks_nothing(self) -> None:
        launch = import_runner("spark_launch")
        marks: list[str] = []
        sent: list[list[str]] = []

        def run(words: list[str], timeout: float) -> tuple[int, str, str]:
            if words[:3] == ["docker", "container", "ls"]:
                return 1, "", ""
            sent.append(words)
            return 0, "", ""

        with self.assertRaises(SlotError):
            launch.launch_in_slot(run, ["docker", "compose", "run", "--no-deps"], 9, on_start=lambda: marks.append("sent"))
        self.assertEqual((marks, sent), ([], []))

    def test_a_free_slot_marks_once_its_command_is_admitted(self) -> None:
        launch = import_runner("spark_launch")
        order: list[str] = []

        def run(words: list[str], timeout: float) -> tuple[int, str, str]:
            if words[:2] == ["docker", "compose"]:
                launched()
                order.append("command")
            return 0, "", ""

        launch.launch_in_slot(run, ["docker", "compose", "run", "--no-deps"], 9, on_start=lambda: order.append("mark"))
        self.assertEqual(order, ["mark", "command"])

    def test_a_malformed_slot_listing_that_exited_0_is_no_free_slot(self) -> None:
        launch = import_runner("spark_launch")
        for listing in ("not a listing\n", "|running|\n", "abc|running\n", f"{'c' * 64}|running|owner\nnot a listing\n"):
            with self.subTest(listing=listing):
                marks: list[str] = []

                def run(words: list[str], timeout: float, listing: str = listing) -> tuple[int, str, str]:
                    return (0, listing, "") if words[:3] == ["docker", "container", "ls"] else (0, "", "")

                with self.assertRaises((SlotError, SlotBusy)):
                    launch.launch_in_slot(run, ["docker", "compose", "run", "--no-deps"], 9, on_start=functools.partial(marks.append, "sent"))
                self.assertEqual(marks, [])

    def test_a_slot_row_needs_a_full_container_id(self) -> None:
        # The ID is what cleanup removes: a row whose ID field holds another container's name is no answer.
        from scripts.stack import spark_slot

        for row in ("other_container|running|o\n", f"{'a' * 63}|running|o\n", f"{'A' * 64}|running|o\n"):
            with self.subTest(length=len(row.split("|")[0])), self.assertRaises(SlotError):
                spark_slot.slot_container(lambda *_a, row=row: CompletedProcess([], 0, row, ""), 9)
        found = spark_slot.slot_container(lambda *_a: CompletedProcess([], 0, f"{'a' * 64}|running|o\n", ""), 9)
        self.assertEqual("a" * 64, found.id if found else None)

    def test_a_slot_listing_of_more_than_one_row_is_no_answer(self) -> None:
        # One name is held by one container at most: two rows are not the engine's answer, so no ID of them is used or removed.
        from scripts.stack import spark_slot

        first, second = "a" * 64, "b" * 64
        # Full IDs, so that the guard against a second row is what refuses these, not the check of the ID.
        for listing in (f"{first}|running|o\n{second}|exited|o\n", f"{first}|running|o\n\n{first}|running|o\n"):
            with self.subTest(rows=listing.count("|") // 2), self.assertRaises(SlotError):
                spark_slot.slot_container(lambda *_a, listing=listing: CompletedProcess([], 0, listing, ""), 9)

    def test_a_listing_of_blank_lines_is_a_free_slot(self) -> None:
        launch = import_runner("spark_launch")
        for listing in ("", "\n", "\n\n", "  \n"):
            with self.subTest(lines=listing.count("\n")):
                order: list[str] = []

                def run(words: list[str], timeout: float, listing: str = listing, order: list[str] = order) -> tuple[int, str, str]:
                    if words[:3] == ["docker", "container", "ls"]:
                        return 0, listing, ""
                    if words[:2] == ["docker", "compose"]:
                        launched()
                        order.append("command")
                    return 0, "", ""

                launch.launch_in_slot(run, ["docker", "compose", "run", "--no-deps"], 9, on_start=functools.partial(order.append, "mark"))
                self.assertEqual(order, ["mark", "command"])

    def test_a_launch_that_failed_before_its_process_started_takes_back_its_marks(self) -> None:
        launch = import_runner("spark_launch")
        registry = registry_in(self)
        entry = registry.add("volume", f"p_{RUN}_data")

        def run(words: list[str], timeout: float) -> tuple[int, str, str]:
            if words[:2] == ["docker", "compose"]:
                raise FileNotFoundError("no docker on the path")
            return 0, "", ""

        with self.assertRaises(FileNotFoundError):
            launch.launch_in_slot(run, ["docker", "compose", "run", "--no-deps"], 9, on_start=lambda: registry.sending(entry))
        self.assertFalse(registry.sent(entry))
        earlier = registry.add("volume", f"p_{RUN}_other")
        registry.sending(earlier)
        launch.launch_in_slot(lambda words, timeout: (0, "", ""), ["docker", "compose", "run", "--no-deps"], 9, on_start=lambda: registry.sending(earlier))
        self.assertTrue(registry.sent(earlier))

    def test_no_runner_marks_a_one_off_outside_the_launch(self) -> None:
        import ast

        for name in self.RUNNERS:
            with self.subTest(runner=name):
                import_runner(name)
                tree = ast.parse((ROOT / "tests" / "e2e" / f"{name}.py").read_text())
                inside = {id(node) for call in ast.walk(tree) if isinstance(call, ast.Call) for keyword in call.keywords if keyword.arg == "on_start"
                          for node in ast.walk(keyword.value)}  # fmt: skip

                # A mark is a call of ``sending`` with ``one_off``, or a ``functools.partial`` of it, which only the ``on_start`` of a launch may hold.
                def marked(node: ast.AST) -> bool:
                    if not isinstance(node, ast.Call) or not any(keyword.arg == "one_off" for keyword in node.keywords):
                        return False
                    target = node.args[0] if isinstance(node.func, ast.Attribute) and node.func.attr == "partial" and node.args else node.func
                    return isinstance(target, ast.Attribute) and target.attr == "sending"

                early = [getattr(node, "lineno", 0) for node in ast.walk(tree) if marked(node) and id(node) not in inside]
                self.assertTrue(any(id(node) in inside for node in ast.walk(tree) if marked(node)))
                self.assertEqual(early, [])


class MinimalSources(unittest.TestCase):
    """No value can reach a record of these runners (the source rules of ``run_minimal``)."""

    def sources(self) -> Iterator[tuple[str, str]]:
        for name in ("catalog_proof", "retention_stack", "snapshot_retention", "bronze_host", "bronze_decode", "bronze_clinical_lab"):
            if present(name):
                yield name, (ROOT / "tests" / "e2e" / f"{name}.py").read_text()

    def test_no_record_of_these_runners_can_hold_a_value(self) -> None:
        for name, source in self.sources():
            with self.subTest(runner=name):
                self.assertEqual([], run_minimal.source_problems(source))


if __name__ == "__main__":
    unittest.main()
